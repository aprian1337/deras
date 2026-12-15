// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Stream and namespace names.

use core::fmt;
use core::str::FromStr;

/// The longest stream name, in bytes.
pub const MAX_NAME_LEN: usize = 255;

/// The namespace every stream belongs to until namespaces arrive (M5).
pub const DEFAULT_NAMESPACE: &str = "default";

/// A stream name: 1 to 255 ASCII letters, digits, `.`, `_` and `-`, and
/// neither `.` nor `..`, so that it is safe in a path, a URL and a metric
/// label. Names are compared byte for byte, so `Orders` and `orders` are two
/// streams.
///
/// ```
/// use deras_meta::StreamName;
///
/// let name: StreamName = "orders.eu".parse()?;
/// assert_eq!(name.as_str(), "orders.eu");
/// assert!("orders eu".parse::<StreamName>().is_err());
/// # Ok::<_, deras_meta::NameError>(())
/// ```
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct StreamName(String);

/// A name that breaks the naming rules.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum NameError {
    /// The name has no bytes.
    #[error("the stream name is empty; give a name such as orders")]
    Empty,
    /// The name is longer than [`MAX_NAME_LEN`].
    #[error("the stream name is {len} bytes, over the limit of {MAX_NAME_LEN}; use a shorter name")]
    TooLong {
        /// Bytes in the name.
        len: usize,
    },
    /// A byte that names do not allow.
    #[error(
        "byte {at} of the stream name is {byte:#04x}, which names do not allow; \
         use ASCII letters, digits, and . _ -"
    )]
    InvalidByte {
        /// Where the byte is.
        at: usize,
        /// The byte.
        byte: u8,
    },
    /// `.` or `..`, which read as directories.
    #[error("a stream cannot be named . or ..; add a letter or digit")]
    Dots,
}

impl StreamName {
    /// Checks `name` against the naming rules.
    ///
    /// # Errors
    ///
    /// The first rule `name` breaks.
    pub fn new(name: &str) -> Result<Self, NameError> {
        if name.is_empty() {
            return Err(NameError::Empty);
        }
        if name.len() > MAX_NAME_LEN {
            return Err(NameError::TooLong { len: name.len() });
        }
        if let Some((at, byte)) = name
            .bytes()
            .enumerate()
            .find(|&(_, b)| !(b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-')))
        {
            return Err(NameError::InvalidByte { at, byte });
        }
        if name == "." || name == ".." {
            return Err(NameError::Dots);
        }
        Ok(Self(name.to_owned()))
    }

    /// The name.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl FromStr for StreamName {
    type Err = NameError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::new(s)
    }
}

impl fmt::Display for StreamName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_follow_the_rules() {
        for good in [
            "a",
            "orders",
            "Orders.EU-2_x",
            "...",
            ".a",
            &"x".repeat(255),
        ] {
            assert_eq!(StreamName::new(good).unwrap().as_str(), good);
        }
        assert_eq!(StreamName::new(""), Err(NameError::Empty));
        assert_eq!(
            StreamName::new(&"x".repeat(256)),
            Err(NameError::TooLong { len: 256 })
        );
        assert_eq!(
            StreamName::new("a/b"),
            Err(NameError::InvalidByte { at: 1, byte: b'/' })
        );
        assert_eq!(
            StreamName::new("é"),
            Err(NameError::InvalidByte { at: 0, byte: 0xc3 })
        );
        assert_eq!(StreamName::new("."), Err(NameError::Dots));
        assert_eq!(StreamName::new(".."), Err(NameError::Dots));
        assert!(
            NameError::InvalidByte { at: 3, byte: b' ' }
                .to_string()
                .contains("0x20")
        );
    }
}
