// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Styles, and the painter that applies them only when color is on.

use std::borrow::Cow;
use std::fmt::{self, Write as _};

/// What a piece of text is. Each style maps to one of the eight basic ANSI
/// colors, so it follows the user's terminal theme, light or dark.
///
/// Color is never the only signal: an error still starts with `error:`, a
/// heading still ends with `:`, so the text reads the same without color.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Style {
    /// The `error:` label. Bold red.
    Error,
    /// The `warning:` label. Bold yellow.
    Warning,
    /// The `fix:` label. Bold cyan.
    Fix,
    /// A heading in help text, such as `Usage:`. Bold and underlined.
    Heading,
    /// Something to type as is: a command, a flag, a value. Bold.
    Literal,
    /// Secondary detail, such as where a value came from. Dim.
    Muted,
    /// A finished step, such as `ready`. Bold green.
    Success,
}

impl Style {
    /// The SGR parameters that turn the style on.
    const fn sgr(self) -> &'static str {
        match self {
            Self::Error => "1;31",
            Self::Warning => "1;33",
            Self::Fix => "1;36",
            Self::Heading => "1;4",
            Self::Literal => "1",
            Self::Muted => "2",
            Self::Success => "1;32",
        }
    }
}

/// Applies styles when its stream has color, and only escapes text when not.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Painter {
    color: bool,
}

impl Painter {
    /// A painter for a stream without color.
    pub const PLAIN: Self = Self { color: false };

    /// A painter for a stream that has color when `color` is true.
    #[must_use]
    pub const fn new(color: bool) -> Self {
        Self { color }
    }

    /// Whether this painter writes escape codes.
    #[must_use]
    pub const fn color(self) -> bool {
        self.color
    }

    /// `text` in `style`, with its control characters escaped. `text` is one
    /// line: a line break in it is shown as `\n`.
    #[must_use]
    pub const fn paint(self, style: Style, text: &str) -> Painted<'_> {
        Painted {
            style: if self.color { Some(style) } else { None },
            text,
        }
    }

    /// `text` with its control characters escaped and no style, for the
    /// plain parts of a line that holds outside text.
    #[must_use]
    pub const fn plain(self, text: &str) -> Painted<'_> {
        Painted { style: None, text }
    }
}

/// Text ready to be written, from [`Painter::paint`].
#[derive(Clone, Copy, Debug)]
pub struct Painted<'a> {
    style: Option<Style>,
    text: &'a str,
}

impl fmt::Display for Painted<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let text = sanitize(self.text);
        match self.style {
            // An empty styled span is left out, so no stray codes are written.
            Some(style) if !text.is_empty() => {
                write!(f, "\x1b[{}m{text}\x1b[0m", style.sgr())
            }
            Some(_) | None => f.write_str(&text),
        }
    }
}

/// `text` with every character that could change the terminal or the layout
/// escaped, so a path, name, or value from outside cannot move the cursor,
/// recolor the screen, reorder the line, or forge a line of output.
///
/// Escaped are the C0 and C1 control characters, DEL, and the Unicode
/// direction overrides and isolates (U+202A to U+202E, U+2066 to U+2069).
/// They are written the way Rust writes them in a string: `\n`, `\t`,
/// `\u{1b}`. Everything else, including any other non-ASCII text, is kept.
/// Text that needs no escaping is returned without a copy.
#[must_use]
pub fn sanitize(text: &str) -> Cow<'_, str> {
    // Printable ASCII is the common case and needs no look at characters.
    if text.bytes().all(|b| (0x20..0x7f).contains(&b)) {
        return Cow::Borrowed(text);
    }
    let Some(first) = text.find(needs_escape) else {
        return Cow::Borrowed(text);
    };
    let mut out = String::with_capacity(text.len() + 8);
    out.push_str(&text[..first]);
    for c in text[first..].chars() {
        if needs_escape(c) {
            match c {
                '\n' => out.push_str("\\n"),
                '\r' => out.push_str("\\r"),
                '\t' => out.push_str("\\t"),
                _ => {
                    let _ = write!(out, "\\u{{{:x}}}", u32::from(c));
                }
            }
        } else {
            out.push(c);
        }
    }
    Cow::Owned(out)
}

const fn needs_escape(c: char) -> bool {
    c.is_control() || matches!(c, '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}')
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    const COLOR: Painter = Painter::new(true);

    #[test]
    fn plain_painter_writes_no_codes() {
        let text = Painter::PLAIN.paint(Style::Error, "error").to_string();
        assert_eq!(text, "error");
    }

    #[test]
    fn every_style_has_its_codes() {
        let paint = |style| COLOR.paint(style, "x").to_string();
        assert_eq!(paint(Style::Error), "\x1b[1;31mx\x1b[0m");
        assert_eq!(paint(Style::Warning), "\x1b[1;33mx\x1b[0m");
        assert_eq!(paint(Style::Fix), "\x1b[1;36mx\x1b[0m");
        assert_eq!(paint(Style::Heading), "\x1b[1;4mx\x1b[0m");
        assert_eq!(paint(Style::Literal), "\x1b[1mx\x1b[0m");
        assert_eq!(paint(Style::Muted), "\x1b[2mx\x1b[0m");
        assert_eq!(paint(Style::Success), "\x1b[1;32mx\x1b[0m");
    }

    #[test]
    fn empty_text_gets_no_codes() {
        assert_eq!(COLOR.paint(Style::Error, "").to_string(), "");
    }

    #[test]
    fn plain_spans_are_escaped_too() {
        assert_eq!(COLOR.plain("a\x1b[2Jb").to_string(), "a\\u{1b}[2Jb");
        assert!(COLOR.color());
        assert!(!Painter::PLAIN.color());
    }

    #[test]
    fn painted_text_is_escaped_inside_the_codes() {
        assert_eq!(
            COLOR.paint(Style::Literal, "a\x1b[31m").to_string(),
            "\x1b[1ma\\u{1b}[31m\x1b[0m"
        );
    }

    #[test]
    fn sanitize_escapes_what_can_change_the_terminal() {
        assert_eq!(sanitize("plain text"), "plain text");
        assert_eq!(sanitize("a\nb\tc\rd"), "a\\nb\\tc\\rd");
        assert_eq!(sanitize("\x1b[2J"), "\\u{1b}[2J");
        assert_eq!(sanitize("\x7f\u{9b}"), "\\u{7f}\\u{9b}");
        assert_eq!(sanitize("\u{0}"), "\\u{0}");
        // Trojan Source: a right-to-left override reorders what follows.
        assert_eq!(sanitize("ab\u{202e}cd"), "ab\\u{202e}cd");
        assert_eq!(sanitize("\u{2066}x\u{2069}"), "\\u{2066}x\\u{2069}");
        assert_eq!(sanitize("café 東京 😀"), "café 東京 😀");
    }

    #[test]
    fn sanitize_borrows_when_nothing_changes() {
        assert!(matches!(sanitize("ascii"), Cow::Borrowed(_)));
        assert!(matches!(sanitize("café"), Cow::Borrowed(_)));
        assert!(matches!(sanitize("a\tb"), Cow::Owned(_)));
    }

    proptest! {
        #[test]
        fn sanitized_text_holds_nothing_that_needs_escaping(text in any::<String>()) {
            let clean = sanitize(&text);
            prop_assert!(!clean.contains(needs_escape));
            if !text.contains(needs_escape) {
                prop_assert_eq!(clean.as_ref(), text.as_str());
            }
        }

        #[test]
        fn painted_text_has_exactly_one_pair_of_codes(text in any::<String>()) {
            let painted = COLOR.paint(Style::Error, &text).to_string();
            let escapes = painted.matches('\x1b').count();
            prop_assert_eq!(escapes, if text.is_empty() { 0 } else { 2 });
        }
    }
}
