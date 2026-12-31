// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! The encoding of `meta`, the message section of a frame (ADR 0007).
//!
//! - `u8`, `u16`, `u32`, `u64`, and `i64` are fixed-width little-endian.
//! - Lengths and counts are unsigned LEB128 varints, shortest form only.
//! - A string is a varint length and UTF-8 bytes; opaque bytes the same
//!   without the UTF-8 rule. A 128-bit ID is 16 raw little-endian bytes.
//! - An optional value is a presence byte, 0 or 1, then the value.
//! - A list is a varint count, then each element.
//!
//! Decoding borrows from the input and never allocates. A list is checked
//! once when its message is decoded and read again, in place, each time it
//! is iterated. Every check rejects any second encoding of a value, so a
//! message that decodes re-encodes to the same bytes.

use core::fmt;

use crate::api::{MessageError, Problem};

/// The longest varint, for `u64::MAX`.
const MAX_VARINT_LEN: usize = 10;

/// Reads fields from the front of a message.
pub struct Reader<'a> {
    buf: &'a [u8],
}

impl<'a> Reader<'a> {
    pub(crate) const fn new(buf: &'a [u8]) -> Self {
        Self { buf }
    }

    pub(crate) const fn remaining(&self) -> usize {
        self.buf.len()
    }

    pub(crate) const fn rest(&self) -> &'a [u8] {
        self.buf
    }

    pub(crate) fn take(
        &mut self,
        len: usize,
        field: &'static str,
    ) -> Result<&'a [u8], MessageError> {
        let Some((head, tail)) = self.buf.split_at_checked(len) else {
            return Err(MessageError::malformed(field, Problem::Truncated));
        };
        self.buf = tail;
        Ok(head)
    }

    pub(crate) fn array<const N: usize>(
        &mut self,
        field: &'static str,
    ) -> Result<[u8; N], MessageError> {
        let Some((head, tail)) = self.buf.split_first_chunk::<N>() else {
            return Err(MessageError::malformed(field, Problem::Truncated));
        };
        self.buf = tail;
        Ok(*head)
    }

    pub(crate) fn u8(&mut self, field: &'static str) -> Result<u8, MessageError> {
        self.array::<1>(field).map(|[byte]| byte)
    }

    /// Reads an unsigned LEB128 varint in its shortest form.
    pub(crate) fn varint(&mut self, field: &'static str) -> Result<u64, MessageError> {
        let mut value: u64 = 0;
        for (i, &byte) in self.buf.iter().take(MAX_VARINT_LEN).enumerate() {
            let group = u64::from(byte & 0x7f);
            // The tenth byte holds only bit 63.
            if i == MAX_VARINT_LEN - 1 && byte > 1 {
                return Err(MessageError::malformed(field, Problem::Varint));
            }
            value |= group << (7 * i);
            if byte & 0x80 == 0 {
                // A zero last byte after the first adds nothing: a longer
                // encoding of a value that fits in fewer bytes.
                if i > 0 && byte == 0 {
                    return Err(MessageError::malformed(field, Problem::Varint));
                }
                self.buf = &self.buf[i + 1..];
                return Ok(value);
            }
        }
        // Ten bytes would have ended the loop above, so the message ran out.
        Err(MessageError::malformed(field, Problem::Truncated))
    }

    /// Reads a varint length or count. A value that cannot fit in what is
    /// left of the message is rejected before anything else reads it: every
    /// counted element takes at least `min_each` bytes.
    pub(crate) fn len(
        &mut self,
        field: &'static str,
        min_each: usize,
    ) -> Result<usize, MessageError> {
        let value = self.varint(field)?;
        match usize::try_from(value) {
            Ok(len) if len.saturating_mul(min_each) <= self.buf.len() => Ok(len),
            _ => Err(MessageError::malformed(field, Problem::Length)),
        }
    }

    /// Checks that nothing follows the last field.
    pub(crate) fn finish(&self, field: &'static str) -> Result<(), MessageError> {
        if self.buf.is_empty() {
            Ok(())
        } else {
            Err(MessageError::malformed(field, Problem::TrailingBytes))
        }
    }
}

/// Bytes the varint encoding of `value` takes.
pub(crate) const fn varint_len(value: u64) -> usize {
    let bits = 64 - value.leading_zeros() as usize;
    if bits == 0 { 1 } else { bits.div_ceil(7) }
}

/// Appends `value` as a varint.
pub(crate) fn put_varint(out: &mut Vec<u8>, value: u64) {
    let mut rest = value;
    while rest >= 0x80 {
        out.push(rest.to_le_bytes()[0] | 0x80);
        rest >>= 7;
    }
    out.push(rest.to_le_bytes()[0]);
}

/// Appends a length or count. Every length the encoder writes is bounded by
/// a slice in memory, which fits in a `u64` on every supported target.
pub(crate) fn put_len(out: &mut Vec<u8>, len: usize) {
    put_varint(out, u64::try_from(len).unwrap_or(u64::MAX));
}

/// How a field is laid out on the wire, for the generated protocol reference.
#[derive(Clone, Copy, Debug)]
pub enum Wire {
    /// A fixed-width little-endian integer: its type, and any limit on it.
    Fixed(&'static str),
    /// Varint length, then UTF-8.
    Str,
    /// Varint length, then bytes.
    Bytes,
    /// 16 bytes, little-endian.
    Uid,
    /// Presence byte, then the value.
    Option(&'static Wire),
    /// Varint count, then the elements.
    List(&'static Wire),
    /// The fields of a structure, in order.
    Struct(&'static Shape),
    /// A `u8` choosing a variant, then that variant's value if it has one.
    Enum(&'static EnumShape),
}

/// A structure's name and fields.
#[derive(Debug)]
pub struct Shape {
    pub name: &'static str,
    pub doc: &'static str,
    pub fields: &'static [FieldShape],
    /// Fields that a message has only if they matter, each with its tag.
    pub tagged: &'static [(u64, FieldShape)],
}

/// One field of a structure.
#[derive(Debug)]
pub struct FieldShape {
    pub name: &'static str,
    pub doc: &'static str,
    pub wire: Wire,
}

/// An enumeration's name and variants.
#[derive(Debug)]
pub struct EnumShape {
    pub name: &'static str,
    pub variants: &'static [VariantShape],
}

/// One variant of an enumeration.
#[derive(Debug)]
pub struct VariantShape {
    pub value: u8,
    pub name: &'static str,
    pub doc: &'static str,
    pub payload: Option<Wire>,
}

/// A value that can be one field of a message.
///
/// Implemented only inside this crate: the layout of every field is part of
/// the protocol, so it is defined once, here.
pub trait Field<'a>: Sized + Copy {
    /// The layout, for the protocol reference.
    const WIRE: Wire;
    /// Reads the field; `field` names it in errors.
    ///
    /// # Errors
    ///
    /// [`MessageError`] if the bytes are not a valid encoding.
    fn read(r: &mut Reader<'a>, field: &'static str) -> Result<Self, MessageError>;
    /// Appends the field.
    fn write(&self, out: &mut Vec<u8>);
}

macro_rules! fixed {
    ($($ty:ty;)*) => {$(
        impl Field<'_> for $ty {
            const WIRE: Wire = Wire::Fixed(stringify!($ty));

            fn read(r: &mut Reader<'_>, field: &'static str) -> Result<Self, MessageError> {
                r.array(field).map(<$ty>::from_le_bytes)
            }

            fn write(&self, out: &mut Vec<u8>) {
                out.extend_from_slice(&self.to_le_bytes());
            }
        }
    )*};
}

fixed! {
    u8;
    u16;
    u32;
    u64;
    i64;
}

/// One byte, 0 or 1.
impl Field<'_> for bool {
    const WIRE: Wire = Wire::Fixed("bool");

    fn read(r: &mut Reader<'_>, field: &'static str) -> Result<Self, MessageError> {
        match r.u8(field)? {
            0 => Ok(false),
            1 => Ok(true),
            value => Err(MessageError::OutOfRange {
                field,
                value: u64::from(value),
            }),
        }
    }

    fn write(&self, out: &mut Vec<u8>) {
        out.push(u8::from(*self));
    }
}

impl<'a> Field<'a> for &'a [u8] {
    const WIRE: Wire = Wire::Bytes;

    fn read(r: &mut Reader<'a>, field: &'static str) -> Result<Self, MessageError> {
        let len = r.len(field, 1)?;
        r.take(len, field)
    }

    fn write(&self, out: &mut Vec<u8>) {
        put_len(out, self.len());
        out.extend_from_slice(self);
    }
}

impl<'a> Field<'a> for &'a str {
    const WIRE: Wire = Wire::Str;

    fn read(r: &mut Reader<'a>, field: &'static str) -> Result<Self, MessageError> {
        let bytes = <&[u8]>::read(r, field)?;
        core::str::from_utf8(bytes).map_err(|_| MessageError::malformed(field, Problem::Utf8))
    }

    fn write(&self, out: &mut Vec<u8>) {
        self.as_bytes().write(out);
    }
}

impl<'a, T: Field<'a>> Field<'a> for Option<T> {
    const WIRE: Wire = Wire::Option(&T::WIRE);

    fn read(r: &mut Reader<'a>, field: &'static str) -> Result<Self, MessageError> {
        match r.u8(field)? {
            0 => Ok(None),
            1 => T::read(r, field).map(Some),
            _ => Err(MessageError::malformed(field, Problem::Presence)),
        }
    }

    fn write(&self, out: &mut Vec<u8>) {
        match self {
            None => out.push(0),
            Some(value) => {
                out.push(1);
                value.write(out);
            }
        }
    }
}

/// Implements [`Field`] for a newtype over a fixed-width integer.
macro_rules! newtype_field {
    ($($ty:ty => $inner:ty;)*) => {$(
        impl Field<'_> for $ty {
            const WIRE: Wire = <$inner as Field<'static>>::WIRE;

            fn read(r: &mut crate::wire::Reader<'_>, field: &'static str) -> Result<Self, MessageError> {
                <$inner as Field<'_>>::read(r, field).map(<$ty>::new)
            }

            fn write(&self, out: &mut Vec<u8>) {
                self.get().write(out);
            }
        }
    )*};
}

newtype_field! {
    crate::Offset => u64;
    crate::NodeId => u64;
    crate::ShardId => u16;
    crate::error::ErrorCode => u16;
    crate::frame::RequestId => u32;
    crate::api::ApiKey => u16;
}

/// Implements [`Field`] for a 128-bit ID stored as 16 little-endian bytes.
macro_rules! uid_field {
    ($($ty:ty;)*) => {$(
        impl Field<'_> for $ty {
            const WIRE: Wire = Wire::Uid;

            fn read(r: &mut Reader<'_>, field: &'static str) -> Result<Self, MessageError> {
                r.array(field).map(<$ty>::from_le_bytes)
            }

            fn write(&self, out: &mut Vec<u8>) {
                out.extend_from_slice(&self.to_le_bytes());
            }
        }
    )*};
}

uid_field! {
    crate::PartitionUid;
    crate::StreamUid;
    crate::ClusterId;
    crate::RequestToken;
    crate::SubscriptionUid;
    crate::MemberId;
}

/// A list of fields: a varint count, then each element.
///
/// A list made with [`List::new`] borrows its elements for encoding. A
/// decoded list keeps the encoded bytes, checked once, and reads each element
/// in place when iterated, so decoding a message never allocates.
///
/// ```
/// use deras_proto::api::List;
///
/// let subjects = List::new(&["orders.eu", "orders.us"]);
/// assert_eq!(subjects.len(), 2);
/// assert_eq!(subjects.iter().last(), Some("orders.us"));
/// ```
#[derive(Clone, Copy)]
pub struct List<'a, T> {
    repr: Repr<'a, T>,
}

#[derive(Clone, Copy)]
enum Repr<'a, T> {
    Slice(&'a [T]),
    Wire {
        bytes: &'a [u8],
        len: usize,
        field: &'static str,
    },
}

impl<'a, T: Field<'a>> List<'a, T> {
    /// A list of `items`, to encode.
    #[must_use]
    pub const fn new(items: &'a [T]) -> Self {
        Self {
            repr: Repr::Slice(items),
        }
    }

    /// The number of elements.
    #[must_use]
    pub const fn len(&self) -> usize {
        match self.repr {
            Repr::Slice(items) => items.len(),
            Repr::Wire { len, .. } => len,
        }
    }

    /// Whether the list has no elements.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The elements, in order.
    #[must_use]
    pub fn iter(&self) -> Iter<'a, T> {
        let inner = match self.repr {
            Repr::Slice(items) => IterRepr::Slice(items.iter()),
            Repr::Wire { bytes, len, field } => IterRepr::Wire {
                reader: Reader::new(bytes),
                left: len,
                field,
            },
        };
        Iter { inner }
    }
}

impl<T> Default for List<'_, T> {
    fn default() -> Self {
        Self {
            repr: Repr::Slice(&[]),
        }
    }
}

impl<'a, T: Field<'a>> IntoIterator for List<'a, T> {
    type Item = T;
    type IntoIter = Iter<'a, T>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

impl<'a, T: Field<'a>> IntoIterator for &List<'a, T> {
    type Item = T;
    type IntoIter = Iter<'a, T>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

impl<'a, T: Field<'a> + PartialEq> PartialEq for List<'a, T> {
    fn eq(&self, other: &Self) -> bool {
        self.len() == other.len() && self.iter().eq(other.iter())
    }
}

impl<'a, T: Field<'a> + Eq> Eq for List<'a, T> {}

impl<'a, T: Field<'a> + fmt::Debug> fmt::Debug for List<'a, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_list().entries(self.iter()).finish()
    }
}

impl<'a, T: Field<'a>> Field<'a> for List<'a, T> {
    const WIRE: Wire = Wire::List(&T::WIRE);

    fn read(r: &mut Reader<'a>, field: &'static str) -> Result<Self, MessageError> {
        // Every element takes at least one byte, which bounds the count by
        // what is left before a single element is read.
        let len = r.len(field, 1)?;
        let start = r.rest();
        for _ in 0..len {
            T::read(r, field)?;
        }
        let used = start.len() - r.remaining();
        Ok(Self {
            repr: Repr::Wire {
                bytes: &start[..used],
                len,
                field,
            },
        })
    }

    fn write(&self, out: &mut Vec<u8>) {
        match self.repr {
            // A decoded list is already in wire form.
            Repr::Wire { bytes, len, .. } => {
                put_len(out, len);
                out.extend_from_slice(bytes);
            }
            Repr::Slice(items) => {
                put_len(out, items.len());
                for item in items {
                    item.write(out);
                }
            }
        }
    }
}

/// The elements of a [`List`].
pub struct Iter<'a, T> {
    inner: IterRepr<'a, T>,
}

enum IterRepr<'a, T> {
    Slice(core::slice::Iter<'a, T>),
    Wire {
        reader: Reader<'a>,
        left: usize,
        field: &'static str,
    },
}

impl<'a, T: Field<'a>> Iterator for Iter<'a, T> {
    type Item = T;

    fn next(&mut self) -> Option<T> {
        match &mut self.inner {
            IterRepr::Slice(items) => items.next().copied(),
            IterRepr::Wire {
                reader,
                left,
                field,
            } => {
                *left = left.checked_sub(1)?;
                // The bytes were checked when the list was decoded, so this
                // read succeeds; if it ever did not, the list would end early
                // rather than panic on input from the network.
                T::read(reader, field).ok()
            }
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let left = match &self.inner {
            IterRepr::Slice(items) => items.len(),
            IterRepr::Wire { left, .. } => *left,
        };
        (left, Some(left))
    }
}

impl<'a, T: Field<'a>> ExactSizeIterator for Iter<'a, T> {}

/// Defines a structure whose fields are encoded one after another, in the
/// order they are declared, and the [`Field`] implementation for it.
macro_rules! wire_struct {
    (
        $(#[doc = $doc:literal])*
        pub struct $name:ident<$lt:lifetime> {
            $( $(#[doc = $fdoc:literal])* pub $field:ident: $ty:ty, )*
        }
    ) => {
        $(#[doc = $doc])*
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        #[non_exhaustive]
        pub struct $name<$lt> {
            $( $(#[doc = $fdoc])* pub $field: $ty, )*
        }
        impl<$lt> $name<$lt> {
            $crate::wire::wire_struct!(@new $( $field: $ty, )*);
        }
        $crate::wire::wire_struct!(@impl $name, $name<$lt>, $lt, [$($doc)*], { $( $field: $ty, [$($fdoc)*] )* });
    };
    (
        $(#[doc = $doc:literal])*
        pub struct $name:ident {
            $( $(#[doc = $fdoc:literal])* pub $field:ident: $ty:ty, )*
        }
    ) => {
        $(#[doc = $doc])*
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        #[non_exhaustive]
        pub struct $name {
            $( $(#[doc = $fdoc])* pub $field: $ty, )*
        }
        impl $name {
            $crate::wire::wire_struct!(@new $( $field: $ty, )*);
        }
        $crate::wire::wire_struct!(@impl $name, $name, 'de, [$($doc)*], { $( $field: $ty, [$($fdoc)*] )* });
    };
    (@new $( $field:ident: $ty:ty, )*) => {
        /// A value with every field, in the order they are encoded.
        #[must_use]
        #[allow(clippy::too_many_arguments, reason = "one argument per field of the message")]
        pub const fn new($( $field: $ty ),*) -> Self {
            Self { $( $field ),* }
        }
    };
    (@impl $name:ident, $self_ty:ty, $lt:lifetime, [$($doc:literal)*], { $( $field:ident: $ty:ty, [$($fdoc:literal)*] )* }) => {
        impl<$lt> $crate::wire::Field<$lt> for $self_ty {
            const WIRE: $crate::wire::Wire = $crate::wire::Wire::Struct(&$crate::wire::Shape {
                name: stringify!($name),
                doc: concat!($($doc, "\n",)*),
                fields: &[$(
                    $crate::wire::FieldShape {
                        name: stringify!($field),
                        doc: concat!($($fdoc, "\n",)*),
                        wire: <$ty as $crate::wire::Field<$lt>>::WIRE,
                    },
                )*],
                tagged: &[],
            });

            fn read(
                r: &mut $crate::wire::Reader<$lt>,
                _field: &'static str,
            ) -> Result<Self, $crate::api::MessageError> {
                Ok(Self {
                    $( $field: <$ty as $crate::wire::Field<$lt>>::read(
                        r,
                        concat!(stringify!($name), ".", stringify!($field)),
                    )?, )*
                })
            }

            fn write(&self, out: &mut Vec<u8>) {
                $( $crate::wire::Field::write(&self.$field, out); )*
            }
        }
    };
}

pub(crate) use wire_struct;
