// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Checks the fuzz targets share.

use deras_proto::api::{ApiKey, Push, Request, Response};
use deras_proto::frame::Kind;

/// Decodes `meta` as the message `kind` of `api_key` at `api_version`. If it
/// decodes, its encoding must decode to the same message and encode to the
/// same bytes again: one canonical form, whatever tags the input skipped.
///
/// # Panics
///
/// If the decoders break that rule.
pub fn check_message(kind: Kind, api_key: ApiKey, api_version: u16, meta: &[u8]) {
    let mut first = Vec::new();
    let mut second = Vec::new();
    match kind {
        Kind::Request => {
            let Ok(message) = Request::decode(api_key, api_version, meta) else {
                return;
            };
            assert_eq!(message.api_key(), api_key);
            message.encode(&mut first);
            let again = Request::decode(api_key, api_version, &first).unwrap();
            assert_eq!(again, message);
            again.encode(&mut second);
        }
        Kind::Response => {
            let Ok(message) = Response::decode(api_key, api_version, meta) else {
                return;
            };
            assert_eq!(message.api_key(), api_key);
            message.encode(&mut first);
            let again = Response::decode(api_key, api_version, &first).unwrap();
            assert_eq!(again, message);
            again.encode(&mut second);
        }
        Kind::Push => {
            let Ok(message) = Push::decode(api_key, api_version, meta) else {
                return;
            };
            message.encode(&mut first);
            let again = Push::decode(api_key, api_version, &first).unwrap();
            assert_eq!(again, message);
            again.encode(&mut second);
        }
        _ => return,
    }
    assert_eq!(first, second);
    assert!(
        first.len() <= meta.len(),
        "the canonical form is never longer"
    );
}
