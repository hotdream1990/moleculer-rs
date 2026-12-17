// Content-Type by file extension, as `mime.contentType(ext)` of mime-types 3 (mime-db 1.54).

#[path = "mime_table.rs"]
mod table;

const DEFAULT: &str = "application/octet-stream";

fn find(ext: &str) -> Option<&'static str> {
    table::TABLE
        .binary_search_by(|(e, _)| (*e).cmp(ext))
        .ok()
        .map(|i| table::TABLE[i].1)
}

/// The Content-Type of a lower-case extension; unknown ones are `application/octet-stream`.
pub(crate) fn content_type(ext: &str) -> &'static str {
    find(ext).unwrap_or(DEFAULT)
}

/// `mime.lookup(ext)`: the type of an extension without its charset.
pub(crate) fn lookup(ext: &str) -> Option<&'static str> {
    find(&ext.to_ascii_lowercase()).map(|t| t.split(';').next().unwrap_or(t))
}
