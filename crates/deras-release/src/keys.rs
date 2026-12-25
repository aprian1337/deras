// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The Ed25519 keys that sign the manifest.

use std::fmt::{self, Write as _};

use aws_lc_rs::signature::{ED25519, Ed25519KeyPair, KeyPair as _, UnparsedPublicKey};

/// Bytes of an Ed25519 public key and of the seed of a private one.
const KEY_LEN: usize = 32;

/// A key that is not one.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("a key is {KEY_LEN} bytes, written as 64 hexadecimal digits")]
pub struct KeyError;

/// The public half of a release key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PublicKey([u8; KEY_LEN]);

impl PublicKey {
    /// Reads a key written as 64 hexadecimal digits.
    ///
    /// # Errors
    ///
    /// [`KeyError`] if the text is not that.
    pub fn from_hex(text: &str) -> Result<Self, KeyError> {
        unhex(text).map(Self).ok_or(KeyError)
    }

    /// The key as 64 hexadecimal digits.
    #[must_use]
    pub fn to_hex(&self) -> String {
        hex(&self.0)
    }

    /// Names the key in a manifest: the start of its digits.
    #[must_use]
    pub fn id(&self) -> String {
        hex(self.0.first_chunk::<8>().unwrap_or(&[0; 8]))
    }
}

/// The keys a program trusts. There are two, so that one can be replaced
/// while programs that know only the other still work.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Trust(Vec<PublicKey>);

impl Trust {
    /// Trusts `keys`.
    #[must_use]
    pub const fn new(keys: Vec<PublicKey>) -> Self {
        Self(keys)
    }

    /// Reads one key a line; `#` starts a comment.
    ///
    /// # Errors
    ///
    /// [`KeyError`] if a line holds something else.
    pub fn from_lines(text: &str) -> Result<Self, KeyError> {
        text.lines()
            .map(|line| line.split('#').next().unwrap_or_default().trim())
            .filter(|line| !line.is_empty())
            .map(PublicKey::from_hex)
            .collect::<Result<_, _>>()
            .map(Self)
    }

    /// Whether there is no key to trust.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Whether the key named `id` is trusted and signed `message`.
    pub(crate) fn verifies(&self, id: &str, message: &[u8], signature: &[u8]) -> bool {
        self.0.iter().filter(|key| key.id() == id).any(|key| {
            UnparsedPublicKey::new(&ED25519, key.0)
                .verify(message, signature)
                .is_ok()
        })
    }
}

/// The private half of a release key. Only the release workflow has one.
pub struct SigningKey(Ed25519KeyPair);

impl fmt::Debug for SigningKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("SigningKey")
            .field(&self.public().id())
            .finish()
    }
}

impl SigningKey {
    /// Reads the seed of a key, written as 64 hexadecimal digits.
    ///
    /// # Errors
    ///
    /// [`KeyError`] if the text is not that.
    pub fn from_hex(text: &str) -> Result<Self, KeyError> {
        let seed: [u8; KEY_LEN] = unhex(text.trim()).ok_or(KeyError)?;
        Ed25519KeyPair::from_seed_unchecked(&seed)
            .map(Self)
            .map_err(|_| KeyError)
    }

    /// Makes a new key from the operating system's randomness, and returns
    /// its seed as 64 hexadecimal digits.
    ///
    /// # Errors
    ///
    /// [`KeyError`] if there is no randomness.
    pub fn generate() -> Result<(Self, String), KeyError> {
        let mut seed = [0; KEY_LEN];
        aws_lc_rs::rand::fill(&mut seed).map_err(|_| KeyError)?;
        let text = hex(&seed);
        Self::from_hex(&text).map(|key| (key, text))
    }

    /// Its public half.
    #[must_use]
    pub fn public(&self) -> PublicKey {
        let mut key = [0; KEY_LEN];
        for (to, from) in key.iter_mut().zip(self.0.public_key().as_ref()) {
            *to = *from;
        }
        PublicKey(key)
    }

    pub(crate) fn sign(&self, message: &[u8]) -> Vec<u8> {
        self.0.sign(message).as_ref().to_vec()
    }
}

pub(crate) fn hex(bytes: &[u8]) -> String {
    bytes.iter().fold(String::new(), |mut text, byte| {
        let _ = write!(text, "{byte:02x}");
        text
    })
}

fn unhex(text: &str) -> Option<[u8; KEY_LEN]> {
    let digit = |b: u8| {
        char::from(b)
            .to_digit(16)
            .and_then(|d| u8::try_from(d).ok())
    };
    if text.len() != KEY_LEN * 2 {
        return None;
    }
    let mut key = [0; KEY_LEN];
    let (pairs, _) = text.as_bytes().as_chunks();
    for (byte, [high, low]) in key.iter_mut().zip(pairs) {
        *byte = digit(*high)? << 4 | digit(*low)?;
    }
    Some(key)
}
