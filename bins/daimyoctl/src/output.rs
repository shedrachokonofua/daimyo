//! Output helpers: tables for humans, JSON for scripts.

use serde::Serialize;
use serde_json::Value;

/// One column of a table: its header and how a row renders into it.
type Column<T> = (&'static str, fn(&T) -> String);

/// A page of rows, as the API returns it.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct Page<T> {
    /// The rows of this page.
    pub items: Vec<T>,
    /// The cursor for the next page, when one exists.
    #[serde(default, rename = "nextCursor")]
    pub next_cursor: Option<String>,
}

impl<T> Page<T> {
    /// A single page holding `items`.
    pub fn from_items(items: Vec<T>) -> Self {
        Self {
            items,
            next_cursor: None,
        }
    }
}

/// How a command renders its result.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Format {
    /// Aligned columns for a terminal.
    #[default]
    Table,
    /// The raw JSON document.
    Json,
}

/// Prints `rows` as `format` dictates.
pub fn print<T: Serialize>(rows: &Page<T>, columns: &[Column<T>], format: Format) {
    match format {
        Format::Json => {
            let value = serde_json::to_value(rows).unwrap_or(Value::Null);
            println!(
                "{}",
                serde_json::to_string_pretty(&value).unwrap_or_default()
            );
        }
        Format::Table => print_table(rows, columns),
    }
}

/// Prints one JSON document.
pub fn print_json<T: Serialize>(value: &T, format: Format) {
    match format {
        Format::Json => println!(
            "{}",
            serde_json::to_string_pretty(value).unwrap_or_default()
        ),
        Format::Table => println!(
            "{}",
            serde_json::to_string_pretty(value).unwrap_or_default()
        ),
    }
}

/// Prints aligned columns.
fn print_table<T>(rows: &Page<T>, columns: &[Column<T>]) {
    if rows.items.is_empty() {
        println!("(no results)");
        return;
    }
    let mut widths: Vec<usize> = columns.iter().map(|(name, _)| name.len()).collect();
    let rendered: Vec<Vec<String>> = rows
        .items
        .iter()
        .map(|row| {
            columns
                .iter()
                .enumerate()
                .map(|(index, (_, render))| {
                    let cell = render(row);
                    widths[index] = widths[index].max(cell.len());
                    cell
                })
                .collect()
        })
        .collect();
    let header: Vec<String> = columns
        .iter()
        .enumerate()
        .map(|(index, (name, _))| format!("{name:<width$}", width = widths[index]))
        .collect();
    println!("{}", header.join("  "));
    for row in rendered {
        let line: Vec<String> = row
            .iter()
            .enumerate()
            .map(|(index, cell)| format!("{cell:<width$}", width = widths[index]))
            .collect();
        println!("{}", line.join("  "));
    }
}
