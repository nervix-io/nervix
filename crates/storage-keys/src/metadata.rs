//! The metadata authority: one stable secret, separate from every wrapping key, from which a node
//! derives its full-width lookup tokens, the keys of authenticated private headers and the
//! identities of configured generations.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Lookup tokens, per-object header keys, fresh object identities and generation
//!   identities, each derived with its own purpose within the scope.
//! - **Depends on.** The crypto boundary's derivation, HMAC and AES-256-GCM.
//! - **Must not know.** Branch keys, stored layouts, Models or runtime policy.
//!
//! A header key is derived per object from a fresh 128-bit object identity, so no two objects
//! share a GCM key and no nonce space is shared across nodes or restored clones; each object's
//! [`Sealer`] numbers its own nonces.

use nervix_crypto::{
    aead::{Key, Sealer},
    mac::LookupKey,
    secret::SecretBytes,
};
use nervix_primitives::sync::Arc;

use crate::{
    derivation::{Context, KeyKind, Selector, derive},
    identity::ConfigurationIdentity,
    names::Name,
};

/// A full-width HMAC-SHA-256 lookup token.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct LookupToken(pub [u8; 32]);

/// One protected object's fresh, immutable identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ObjectId([u8; 16]);

impl ObjectId {
    /// A fresh identity from secure randomness.
    #[must_use]
    pub fn fresh() -> Self {
        Self(nervix_crypto::random::bytes())
    }

    #[must_use]
    pub fn from_bytes(bytes: [u8; 16]) -> Self {
        Self(bytes)
    }

    #[must_use]
    pub fn to_bytes(self) -> [u8; 16] {
        self.0
    }
}

/// The adopted metadata authority of one scope.
pub struct MetadataAuthority {
    scope: Name,
    secret: Arc<SecretBytes<32>>,
    lookup: LookupKey,
}

impl MetadataAuthority {
    pub(crate) fn new(scope: Name, secret: Arc<SecretBytes<32>>) -> Self {
        let lookup_secret = derive::<32>(&secret, &scope, &Context::LookupToken);
        Self {
            lookup: LookupKey::new(&lookup_secret),
            scope,
            secret,
        }
    }

    pub(crate) fn secret(&self) -> &Arc<SecretBytes<32>> {
        &self.secret
    }

    /// The full-width token locating `identity`'s candidates.
    #[must_use]
    pub fn lookup_token(&self, identity: &Selector) -> LookupToken {
        LookupToken(self.lookup.tag(identity.encoded()))
    }

    /// Whether `token` is `identity`'s token, compared in constant time.
    #[must_use]
    pub fn verify_lookup_token(&self, identity: &Selector, token: &LookupToken) -> bool {
        self.lookup.verify(identity.encoded(), &token.0)
    }

    fn header_secret(&self, object: &ObjectId) -> SecretBytes<32> {
        derive::<32>(
            &self.secret,
            &self.scope,
            &Context::PrivateHeader { object: &object.0 },
        )
    }

    /// The one sealer of a new object's private header.
    #[must_use]
    pub fn header_sealer(&self, object: &ObjectId) -> Sealer {
        Key::new(&self.header_secret(object)).into_sealer()
    }

    /// The key that opens an object's private header.
    #[must_use]
    pub fn header_key(&self, object: &ObjectId) -> Key {
        Key::new(&self.header_secret(object))
    }

    /// The opaque identity of one configured generation.
    pub(crate) fn identity(
        &self,
        kind: KeyKind,
        name: &Name,
        generation: &Name,
    ) -> ConfigurationIdentity {
        let derived = derive::<32>(
            &self.secret,
            &self.scope,
            &Context::ConfigurationIdentity {
                kind,
                name,
                generation,
            },
        );
        ConfigurationIdentity::from_bytes(*derived.expose())
    }
}
