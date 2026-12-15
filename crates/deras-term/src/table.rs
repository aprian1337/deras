// SPDX-FileCopyrightText: 2026 The Deras Authors
// SPDX-License-Identifier: Apache-2.0

//! Aligned columns.

use std::fmt::Write as _;

use unicode_width::UnicodeWidthStr as _;

use crate::style::{Painter, Style, sanitize};

/// Spaces between two columns.
const GAP: usize = 2;

/// Rows of text in aligned columns, for help text and lists.
///
/// Columns are as wide as their widest cell, measured in terminal columns
/// (so `東京` counts as four), with two spaces between them. The last cell
/// of a row is never padded and empty cells at the end are dropped, so no
/// line ends in spaces. A row may have fewer cells than others. Cells are
/// escaped like all outside text.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Table {
    header: Option<Vec<String>>,
    rows: Vec<Vec<String>>,
    styles: Vec<Option<Style>>,
}

impl Table {
    /// An empty table without a header.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            header: None,
            rows: Vec::new(),
            styles: Vec::new(),
        }
    }

    /// Sets a header row, shown in [`Style::Heading`].
    #[must_use]
    pub fn header<I, S>(mut self, cells: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.header = Some(cells.into_iter().map(Into::into).collect());
        self
    }

    /// Shows the cells of `column` (from 0) in `style`.
    #[must_use]
    pub fn style(mut self, column: usize, style: Style) -> Self {
        if self.styles.len() <= column {
            self.styles.resize(column + 1, None);
        }
        self.styles[column] = Some(style);
        self
    }

    /// Adds a row.
    pub fn row<I, S>(&mut self, cells: I)
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.rows.push(cells.into_iter().map(Into::into).collect());
    }

    /// The table as text, every line indented by `indent` spaces and ending
    /// in a line break, or empty when there are no rows.
    #[must_use]
    pub fn render(&self, painter: Painter, indent: usize) -> String {
        if self.rows.is_empty() {
            return String::new();
        }
        let all = || self.header.iter().chain(&self.rows);
        let columns = all().map(Vec::len).max().unwrap_or(0);
        let mut widths = vec![0; columns];
        for row in all() {
            for (width, cell) in widths.iter_mut().zip(row) {
                *width = (*width).max(sanitize(cell).width());
            }
        }
        let mut out = String::new();
        if let Some(header) = &self.header {
            line(&mut out, painter, indent, header, &widths, |_| {
                Some(Style::Heading)
            });
        }
        for row in &self.rows {
            line(&mut out, painter, indent, row, &widths, |column| {
                self.styles.get(column).copied().flatten()
            });
        }
        out
    }
}

fn line(
    out: &mut String,
    painter: Painter,
    indent: usize,
    cells: &[String],
    widths: &[usize],
    style: impl Fn(usize) -> Option<Style>,
) {
    // Empty cells at the end would only leave spaces at the end of the line.
    let Some(last) = cells.iter().rposition(|cell| !cell.is_empty()) else {
        out.push('\n');
        return;
    };
    let cells = &cells[..=last];
    let _ = write!(out, "{:indent$}", "");
    for (column, cell) in cells.iter().enumerate() {
        let text = match style(column) {
            Some(style) => painter.paint(style, cell),
            None => painter.plain(cell),
        };
        let _ = write!(out, "{text}");
        if column + 1 < cells.len() {
            let pad = widths[column] - sanitize(cell).width() + GAP;
            let _ = write!(out, "{:pad$}", "");
        }
    }
    out.push('\n');
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn aligns_columns_without_trailing_spaces() {
        let mut table = Table::new().header(["NAME", "PARTITIONS", "RETENTION"]);
        table.row(["orders", "12", "7d"]);
        table.row(["payments.eu", "3", ""]);
        table.row(["", ""]);
        table.row(["x"]);
        let text = table.render(Painter::PLAIN, 0);
        insta::assert_snapshot!(text, @"
        NAME         PARTITIONS  RETENTION
        orders       12          7d
        payments.eu  3

        x
        ");
        assert!(text.lines().all(|l| !l.ends_with(' ')));
    }

    #[test]
    fn measures_terminal_columns_not_bytes() {
        let mut table = Table::new();
        table.row(["東京", "a"]);
        table.row(["café", "b"]);
        table.row(["ab", "c"]);
        insta::assert_snapshot!(table.render(Painter::PLAIN, 2), @"
          東京  a
          café  b
          ab    c
        ");
    }

    #[test]
    fn escaped_cells_are_measured_as_shown() {
        let mut table = Table::new();
        table.row(["a\tb", "x"]);
        table.row(["abcd", "y"]);
        assert_eq!(table.render(Painter::PLAIN, 0), "a\\tb  x\nabcd  y\n");
    }

    #[test]
    fn styles_cells_but_pads_outside_the_codes() {
        let mut table = Table::new().style(0, Style::Literal).style(2, Style::Muted);
        table.row(["--shards N", "number of shards", ""]);
        table.row(["-q", "quiet"]);
        let text = table.render(Painter::new(true), 2).replace('\x1b', "\\e");
        insta::assert_snapshot!(text, @r"
          \e[1m--shards N\e[0m  number of shards
          \e[1m-q\e[0m          quiet
        ");
    }

    #[test]
    fn header_is_a_heading() {
        let mut table = Table::new().header(["A"]);
        table.row(["b"]);
        assert_eq!(
            table.render(Painter::new(true), 0),
            "\x1b[1;4mA\x1b[0m\nb\n"
        );
    }

    #[test]
    fn empty_table_renders_nothing() {
        assert_eq!(Table::new().header(["A"]).render(Painter::PLAIN, 0), "");
    }
}
