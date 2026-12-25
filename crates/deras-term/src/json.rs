// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! JSON output without a serialization framework.
//!
//! Every machine-readable result is one JSON object on one line. Field names
//! are `snake_case`, stable, and documented with the command; each document
//! carries `kind`, naming what it describes, and `schema`, a number that only
//! goes up when a field is removed or changes meaning. Adding a field does
//! not change `schema`, so readers ignore fields they do not know.
//!
//! The writer closes each object and array when it goes out of scope, so a
//! document cannot be left unbalanced.
//!
//! ```
//! let line = deras_term::json::document("config_validation", 1, |doc| {
//!     doc.bool("valid", true);
//!     doc.array("problems");
//! });
//! assert_eq!(line, "{\"kind\":\"config_validation\",\"schema\":1,\"valid\":true,\"problems\":[]}\n");
//! ```

use std::fmt::Write as _;

/// Builds one document: an object that starts with `kind` and `schema`,
/// filled by `fill`, followed by a line break.
#[must_use]
pub fn document(kind: &str, schema: u32, fill: impl FnOnce(&mut Object<'_>)) -> String {
    let mut out = String::with_capacity(256);
    {
        let mut doc = Object::open(&mut out);
        doc.str("kind", kind);
        doc.uint("schema", u64::from(schema));
        fill(&mut doc);
    }
    out.push('\n');
    out
}

/// An open JSON object. It is closed when dropped.
#[derive(Debug)]
pub struct Object<'a> {
    out: &'a mut String,
    empty: bool,
}

impl<'a> Object<'a> {
    fn open(out: &'a mut String) -> Self {
        out.push('{');
        Self { out, empty: true }
    }

    fn key(&mut self, key: &str) {
        if !self.empty {
            self.out.push(',');
        }
        self.empty = false;
        string(self.out, key);
        self.out.push(':');
    }

    /// Adds a string field.
    pub fn str(&mut self, key: &str, value: &str) {
        self.key(key);
        string(self.out, value);
    }

    /// Adds a string field, or `null` for `None`.
    pub fn opt_str(&mut self, key: &str, value: Option<&str>) {
        match value {
            Some(value) => self.str(key, value),
            None => self.null(key),
        }
    }

    /// Adds a whole number field.
    pub fn uint(&mut self, key: &str, value: u64) {
        self.key(key);
        let _ = write!(self.out, "{value}");
    }

    /// As [`int`](Self::int), or `null` for `None`.
    pub fn opt_int(&mut self, key: &str, value: Option<i64>) {
        match value {
            Some(value) => self.int(key, value),
            None => self.null(key),
        }
    }

    /// Adds a whole number field that may be below zero.
    pub fn int(&mut self, key: &str, value: i64) {
        self.key(key);
        let _ = write!(self.out, "{value}");
    }

    /// Adds a boolean field.
    pub fn bool(&mut self, key: &str, value: bool) {
        self.key(key);
        self.out.push_str(if value { "true" } else { "false" });
    }

    /// Adds a `null` field.
    pub fn null(&mut self, key: &str) {
        self.key(key);
        self.out.push_str("null");
    }

    /// Adds an object field and returns it to fill.
    pub fn object(&mut self, key: &str) -> Object<'_> {
        self.key(key);
        Object::open(self.out)
    }

    /// Adds an array field and returns it to fill.
    pub fn array(&mut self, key: &str) -> Array<'_> {
        self.key(key);
        Array::open(self.out)
    }
}

impl Drop for Object<'_> {
    fn drop(&mut self) {
        self.out.push('}');
    }
}

/// An open JSON array. It is closed when dropped.
#[derive(Debug)]
pub struct Array<'a> {
    out: &'a mut String,
    empty: bool,
}

impl<'a> Array<'a> {
    fn open(out: &'a mut String) -> Self {
        out.push('[');
        Self { out, empty: true }
    }

    fn next(&mut self) {
        if !self.empty {
            self.out.push(',');
        }
        self.empty = false;
    }

    /// Adds a string.
    pub fn str(&mut self, value: &str) {
        self.next();
        string(self.out, value);
    }

    /// Adds a whole number.
    pub fn uint(&mut self, value: u64) {
        self.next();
        let _ = write!(self.out, "{value}");
    }

    /// Adds an object and returns it to fill.
    pub fn object(&mut self) -> Object<'_> {
        self.next();
        Object::open(self.out)
    }
}

impl Drop for Array<'_> {
    fn drop(&mut self) {
        self.out.push(']');
    }
}

/// Writes `text` as a JSON string (RFC 8259): quotes, backslashes, and
/// control characters escaped, everything else as UTF-8. The output is
/// plain ASCII except for the text's own non-ASCII characters, so it never
/// holds a raw escape code either.
fn string(out: &mut String, text: &str) {
    out.reserve(text.len());
    out.push('"');
    let mut start = 0;
    for (i, byte) in text.bytes().enumerate() {
        let escape = match byte {
            b'"' => "\\\"",
            b'\\' => "\\\\",
            b'\n' => "\\n",
            b'\r' => "\\r",
            b'\t' => "\\t",
            0x08 => "\\b",
            0x0c => "\\f",
            0x00..=0x1f | 0x7f => "",
            _ => continue,
        };
        out.push_str(&text[start..i]);
        if escape.is_empty() {
            let _ = write!(out, "\\u{byte:04x}");
        } else {
            out.push_str(escape);
        }
        start = i + 1;
    }
    out.push_str(&text[start..]);
    out.push('"');
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;
    use serde_json::{Value, json};

    use super::*;

    fn parse(line: &str) -> Value {
        assert!(line.ends_with('\n'));
        assert_eq!(line.matches('\n').count(), 1, "one line: {line:?}");
        serde_json::from_str(line).unwrap()
    }

    #[test]
    fn builds_nested_documents() {
        let line = document("thing", 3, |doc| {
            doc.str("name", "a \"b\" \\ c");
            doc.opt_str("missing", None);
            doc.opt_str("present", Some("x"));
            doc.uint("big", u64::MAX);
            doc.int("below", i64::MIN);
            doc.bool("yes", true);
            doc.bool("no", false);
            {
                let mut list = doc.array("list");
                list.str("s");
                list.uint(7);
                let mut inner = list.object();
                inner.null("n");
            }
            let mut empty = doc.object("empty");
            let _ = empty.array("nothing");
        });
        insta::assert_snapshot!(line, @r#"{"kind":"thing","schema":3,"name":"a \"b\" \\ c","missing":null,"present":"x","big":18446744073709551615,"below":-9223372036854775808,"yes":true,"no":false,"list":["s",7,{"n":null}],"empty":{"nothing":[]}}"#);
        assert_eq!(
            parse(&line),
            json!({
                "kind": "thing", "schema": 3, "name": "a \"b\" \\ c", "missing": null,
                "present": "x", "big": u64::MAX, "below": i64::MIN, "yes": true, "no": false,
                "list": ["s", 7, {"n": null}], "empty": {"nothing": []},
            })
        );
    }

    #[test]
    fn escapes_control_characters() {
        let line = document("k", 1, |doc| {
            doc.str("s", "\n\r\t\u{8}\u{c}\u{0}\u{1b}\u{7f}é");
        });
        assert_eq!(
            line,
            "{\"kind\":\"k\",\"schema\":1,\"s\":\"\\n\\r\\t\\b\\f\\u0000\\u001b\\u007fé\"}\n"
        );
    }

    proptest! {
        #[test]
        fn any_string_round_trips(key in any::<String>(), value in any::<String>()) {
            prop_assume!(key != "a");
            let line = document("k", 1, |doc| {
                doc.str(&key, &value);
                doc.array("a").str(&value);
            });
            prop_assert!(!line.contains('\x1b'));
            let parsed = parse(&line);
            prop_assert_eq!(parsed.get(&key).and_then(Value::as_str), Some(value.as_str()));
            prop_assert_eq!(parsed["a"][0].as_str(), Some(value.as_str()));
        }
    }
}
