//! Cryptography Nervix obtains from AWS-LC.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** TLS providers, SHA-2 digests, secure randomness, signatures, password and key derivation, authenticated encryption, key wrapping, keyed lookup tags, fixed-width secrets and backend status.
//! - **Depends on.** AWS-LC, rustls, primitive ownership/initialization and typed reports.
//! - **Must not know.** Models, graphs, connectors, credentials formats or runtime policy.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the AWS-LC cryptography boundary")
)]

pub mod aead;
pub mod digest;
pub mod ecdsa;
pub mod ed25519;
pub mod jws;
pub mod kdf;
pub mod key_wrap;
pub mod mac;
pub mod ml_dsa;
pub mod password;
pub mod provider;
pub mod random;
pub mod rsa;
pub mod secret;
pub mod tls;

#[cfg(test)]
mod digest_tests;

#[cfg(test)]
mod ecdsa_tests;

#[cfg(test)]
mod rsa_tests;

#[cfg(test)]
mod symmetric_tests;
