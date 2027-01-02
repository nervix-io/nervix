//! Outside the layer order: a BigQuery client is accepted exactly when it signs in one way and, as a
//! service account, sends its credential to Google alone.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the choice of a BigQuery client's sign-in")
)]

use nervix_arbitrary::Entropy;

use super::*;

/// What a generated value stands for, which is known from how it was put together.
struct Made {
    value: String,
    /// Whether a client that signs in as a service account may have the value.
    serves_an_account: bool,
}

/// A label of a host name, as Google's projects and locations have them.
fn label(entropy: &mut Entropy<'_>) -> String {
    let mut label = String::from(entropy.pick(["a", "Z", "7"]));
    for _ in 0..entropy.boundary_biased(0..=61) {
        label.push_str(entropy.pick(["b", "0", "-", "Q"]));
    }
    label.push_str(entropy.pick(["c", "9"]));
    label
}

/// An HTTPS origin: Google's own address of `service`, or one that only resembles it.
fn origin(entropy: &mut Entropy<'_>, service: &str, other_service: &str) -> Made {
    let location = label(entropy);
    let genuine = |host: String| Made {
        value: format!("https://{host}"),
        serves_an_account: true,
    };
    let foreign = |host: String| Made {
        value: format!("https://{host}"),
        serves_an_account: false,
    };
    match entropy.byte() % 16 {
        0..=3 => genuine(format!("{service}.googleapis.com")),
        4 | 5 => genuine(format!("{service}.{location}.rep.googleapis.com")),
        // The port of HTTPS names the same address.
        6 => genuine(format!("{service}.googleapis.com:443")),
        7 => genuine(format!("{service}.googleapis.com/")),
        8 => foreign(format!("{service}.googleapis.com:8443")),
        9 => foreign(format!("{service}.googleapis.com.{location}.example")),
        10 => foreign(format!("{location}{service}.googleapis.com")),
        11 => foreign(format!("{location}.googleapis.com")),
        12 => foreign(format!("{other_service}.googleapis.com")),
        13 => foreign(format!(
            "{service}.{location}.{location}.rep.googleapis.com"
        )),
        14 => foreign(format!("{service}-{location}.rep.googleapis.com")),
        _ => foreign("127.0.0.1:9050".to_owned()),
    }
}

/// The address of a service account, or a text with one thing wrong in it.
fn account(entropy: &mut Entropy<'_>) -> Made {
    let name = label(entropy);
    let project = label(entropy);
    let valid = |value: String| Made {
        value,
        serves_an_account: true,
    };
    let broken = |value: String| Made {
        value,
        serves_an_account: false,
    };
    match entropy.byte() % 16 {
        0..=5 => valid(format!("{name}@{project}.iam.gserviceaccount.com")),
        6 => valid(format!("{name}_x.y@developer.gserviceaccount.com")),
        7 => broken(format!("{name}@{project}.example.com")),
        8 => broken(format!("{name}{project}.iam.gserviceaccount.com")),
        9 => broken(format!("@{project}.iam.gserviceaccount.com")),
        10 => broken(format!("{name}@@{project}.iam.gserviceaccount.com")),
        11 => broken(format!("{name}@gserviceaccount.com")),
        12 => broken(format!("{name}@{project}..iam.gserviceaccount.com")),
        13 => broken(format!("{name}/../x@{project}.iam.gserviceaccount.com")),
        14 => broken(format!("{name}@{project}.iam.gserviceaccount.com?x")),
        // Longer than any address of a mailbox can be.
        _ => broken(format!(
            "{}@{project}.iam.gserviceaccount.com",
            "n".repeat(254)
        )),
    }
}

/// One way a client breaks the rules of its sign-in.
#[derive(Debug, PartialEq, Eq)]
enum Fault {
    NoMethod,
    BothMethods,
    OwnTrustRoot,
    Value(&'static str),
}

/// What the refusal says is wrong.
fn named_by(refusal: &ClientConfigSchemaError) -> Fault {
    match refusal {
        ClientConfigSchemaError::MissingKeyGroup { groups } => {
            assert_eq!(*groups, [&["token_file"], &["workload_service_account"]]);
            Fault::NoMethod
        }
        ClientConfigSchemaError::MutuallyExclusive { first, second } => {
            assert_eq!(*second, "workload_service_account");
            match *first {
                "token_file" => Fault::BothMethods,
                "tls_ca_file" => Fault::OwnTrustRoot,
                other => panic!("the sign-in does not exclude '{other}'"),
            }
        }
        ClientConfigSchemaError::InvalidValue { key, .. } => match key.as_str() {
            "endpoint" => Fault::Value("endpoint"),
            "write_endpoint" => Fault::Value("write_endpoint"),
            "workload_service_account" => Fault::Value("workload_service_account"),
            other => panic!("the generator gives '{other}' a valid value"),
        },
        other => panic!("the sign-in is refused for its own rules, found {other}"),
    }
}

#[test]
fn bolero_a_client_signs_in_one_way_and_sends_an_accounts_credential_to_google_alone() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(256)
        .for_each(|bytes: &[u8]| {
            let mut entropy = Entropy::new(bytes);
            let writes_account = entropy.flag();
            // Mostly exactly one method, so that the other rules are reached.
            let writes_token = match entropy.byte() % 8 {
                0 => writes_account,
                _ => !writes_account,
            };
            let writes_trust_root = entropy.byte().is_multiple_of(4);
            let endpoint = origin(&mut entropy, "bigquery", "bigquerystorage");
            let write_endpoint = origin(&mut entropy, "bigquerystorage", "bigquery");
            let account = account(&mut entropy);

            let mut entries = Vec::new();
            let mut write = |key: &str, value: &str| {
                entries.push(ClientConfigEntry {
                    key: key.to_owned(),
                    value: value.to_owned(),
                });
            };
            write("endpoint", &endpoint.value);
            write("project", "nervix-test");
            write("dataset", "lab");
            write("connect_timeout_ms", "5000");
            if writes_token {
                write("token_file", "/mount/token");
            }
            if writes_account {
                write("workload_service_account", &account.value);
            }
            if writes_trust_root {
                write("tls_ca_file", "/mount/ca.pem");
            }
            // The entries of `CONFIG` are checked alone and with those of the block.
            let reads_block = entropy.flag();
            if reads_block {
                write("write_endpoint", &write_endpoint.value);
                write("timeout_ms", "30000");
            }

            let mut faults = Vec::new();
            match (writes_token, writes_account) {
                (false, false) => faults.push(Fault::NoMethod),
                (true, true) => faults.push(Fault::BothMethods),
                (true, false) | (false, true) => {}
            }
            if writes_account {
                if writes_trust_root {
                    faults.push(Fault::OwnTrustRoot);
                }
                if !account.serves_an_account {
                    faults.push(Fault::Value("workload_service_account"));
                }
                if !endpoint.serves_an_account {
                    faults.push(Fault::Value("endpoint"));
                }
                if reads_block && !write_endpoint.serves_an_account {
                    faults.push(Fault::Value("write_endpoint"));
                }
            }
            match validate_bigquery_client_config(&entries) {
                Ok(()) => assert!(faults.is_empty(), "{faults:?} passed: {entries:?}"),
                Err(refusal) => {
                    let named = named_by(refusal.current_context());
                    assert!(
                        faults.contains(&named),
                        "{named:?} of {faults:?}: {entries:?}"
                    );
                }
            }
        });
}
