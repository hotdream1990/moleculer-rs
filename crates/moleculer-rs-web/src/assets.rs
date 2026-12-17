// Static files, as moleculer-web's `settings.assets` served by serve-static 2 and send 1.
// Any failure is a miss, so the request goes on to the 404 answer like serve-static's `next`.

use std::{
    io::SeekFrom,
    path::{Path, PathBuf},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use bytes::Bytes;
use hyper::{HeaderMap, Method, header::HeaderValue, http::request::Parts};
use percent_encoding::percent_decode_str;
use tokio::io::AsyncSeekExt;

use crate::{
    mime::content_type,
    response::{Body, Resp, set_header},
    static_http::{
        Ranges, encode_url, escape_html, http_date, is_fresh, parse_range, precondition_failed,
        range_fresh,
    },
};

const MAX_AGE_LIMIT: Duration = Duration::from_secs(60 * 60 * 24 * 365);

/// Options of serve-static and send.
#[derive(Debug, Clone)]
pub struct AssetsOptions {
    /// `Cache-Control` max-age. Default: none.
    pub max_age: Duration,
    /// Files to serve for a folder. Default: `index.html`.
    pub index: Vec<String>,
    /// Extensions to try when the file is not found.
    pub extensions: Vec<String>,
    /// Serve files and folders that start with a dot. Default: false.
    pub dotfiles: bool,
    /// Send `ETag`. Default: true.
    pub etag: bool,
    /// Send `Last-Modified`. Default: true.
    pub last_modified: bool,
    /// Send `Cache-Control`. Default: true.
    pub cache_control: bool,
    /// Add `immutable` to `Cache-Control`.
    pub immutable: bool,
    /// Answer `Range` requests. Default: true.
    pub accept_ranges: bool,
    /// Redirect a folder to its slash form. Default: true.
    pub redirect: bool,
}

impl Default for AssetsOptions {
    fn default() -> Self {
        Self {
            max_age: Duration::ZERO,
            index: vec!["index.html".into()],
            extensions: Vec::new(),
            dotfiles: false,
            etag: true,
            last_modified: true,
            cache_control: true,
            immutable: false,
            accept_ranges: true,
            redirect: true,
        }
    }
}

/// moleculer-web's `settings.assets`: `{ folder, options }`.
#[derive(Debug, Clone)]
pub struct Assets {
    /// The folder to serve.
    pub folder: PathBuf,
    /// Options.
    pub options: AssetsOptions,
}

impl Assets {
    /// Serves `folder` with the default options.
    pub fn new(folder: impl Into<PathBuf>) -> Self {
        Self {
            folder: folder.into(),
            options: AssetsOptions::default(),
        }
    }
}

struct Found {
    path: PathBuf,
    len: u64,
    modified: SystemTime,
}

/// Serves the request from the folder; `None` when there is no such file.
pub(crate) async fn serve(assets: &Assets, parts: &Parts, headers: HeaderMap) -> Option<Resp> {
    if parts.method != Method::GET && parts.method != Method::HEAD {
        return None;
    }
    let raw = parts.uri.path();
    let decoded = percent_decode_str(raw).decode_utf8().ok()?;
    if decoded.contains('\0') {
        return None;
    }
    // Lexical `normalize('./' + path)`; leaving the folder is a miss.
    let mut names: Vec<&str> = Vec::new();
    for name in decoded.split('/') {
        match name {
            "" | "." => {}
            ".." => {
                names.pop()?;
            }
            name => names.push(name),
        }
    }
    let opts = &assets.options;
    let climbs = |n: &&str| n.split('\\').any(|s| s == "..");
    if names.iter().any(climbs) || (!opts.dotfiles && names.iter().any(|n| is_dotfile(n))) {
        return None;
    }
    let root = std::path::absolute(&assets.folder).ok()?;
    let path = names.iter().fold(root, |p, n| p.join(n));
    let slash = raw.ends_with('/');
    let found = if slash && !opts.index.is_empty() {
        let mut found = None;
        for index in &opts.index {
            found = stat_file(&path.join(index)).await;
            if found.is_some() {
                break;
            }
        }
        found?
    } else {
        match tokio::fs::metadata(&path).await {
            Ok(meta) if meta.is_dir() => return redirect(assets, parts, slash, headers),
            Ok(_) if slash => return None,
            Ok(meta) => Found::of(path, &meta)?,
            Err(_) if slash || has_ext(&path) => return None,
            Err(_) => {
                let mut found = None;
                for ext in &opts.extensions {
                    let mut with = path.clone().into_os_string();
                    with.push(format!(".{ext}"));
                    found = stat_file(Path::new(&with)).await;
                    if found.is_some() {
                        break;
                    }
                }
                found?
            }
        }
    };
    send(opts, parts, headers, found).await
}

async fn stat_file(path: &Path) -> Option<Found> {
    let meta = tokio::fs::metadata(path).await.ok()?;
    Found::of(path.to_owned(), &meta)
}

impl Found {
    fn of(path: PathBuf, meta: &std::fs::Metadata) -> Option<Self> {
        meta.is_file().then(|| Self {
            path,
            len: meta.len(),
            modified: meta.modified().unwrap_or(UNIX_EPOCH),
        })
    }
}

/// `send`: headers, conditional and range handling, then the bytes.
async fn send(
    opts: &AssetsOptions,
    parts: &Parts,
    mut out: HeaderMap,
    file: Found,
) -> Option<Resp> {
    let req = &parts.headers;
    let get = |name: &str| req.get(name).and_then(|v| v.to_str().ok());
    // Node rounds file times to the nearest millisecond (`fs.Stats.mtime`).
    let nanos = file
        .modified
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let millis = (nanos + 500_000) / 1_000_000;
    let etag = format!("W/\"{:x}-{:x}\"", file.len, millis);
    let modified = http_date(millis as u64 / 1000);
    if opts.accept_ranges {
        put(&mut out, "Accept-Ranges", "bytes");
    }
    if opts.cache_control {
        let max_age = opts.max_age.min(MAX_AGE_LIMIT).as_secs();
        let immutable = if opts.immutable { ", immutable" } else { "" };
        put(
            &mut out,
            "Cache-Control",
            &format!("public, max-age={max_age}{immutable}"),
        );
    }
    if opts.last_modified {
        put(&mut out, "Last-Modified", &modified);
    }
    if opts.etag {
        put(&mut out, "ETag", &etag);
    }
    let ext = file
        .path
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or_default();
    put(
        &mut out,
        "Content-Type",
        content_type(&ext.to_ascii_lowercase()),
    );
    let (has_etag, has_modified) = (
        opts.etag.then_some(&*etag),
        opts.last_modified.then_some(&*modified),
    );
    if precondition_failed(
        get("if-match"),
        get("if-unmodified-since"),
        has_etag,
        has_modified,
    ) {
        return None;
    }
    if is_fresh(req, has_etag, has_modified) {
        for name in [
            "content-encoding",
            "content-language",
            "content-length",
            "content-range",
            "content-type",
        ] {
            out.remove(name);
        }
        return Some(resp(304, out, Bytes::new()));
    }
    let (mut status, mut start, mut len) = (200, 0, file.len);
    let ranged = get("range").is_some_and(|r| r.trim_start_matches(' ').starts_with("bytes="));
    if opts.accept_ranges && ranged && range_fresh(get("if-range"), has_etag, has_modified) {
        match parse_range(get("range").unwrap_or_default(), file.len) {
            Ranges::Unsatisfiable => return None,
            Ranges::One(s, e) => {
                status = 206;
                put(
                    &mut out,
                    "Content-Range",
                    &format!("bytes {s}-{e}/{}", file.len),
                );
                (start, len) = (s, e - s + 1);
            }
            Ranges::Other => {}
        }
    }
    out.insert("content-length", HeaderValue::from(len));
    if parts.method == Method::HEAD {
        return Some(resp(status, out, Bytes::new()));
    }
    let body = open(&file.path, start).await.ok()?;
    Some(Resp {
        status,
        reason: None,
        headers: out,
        body: Body::File(body, len),
    })
}

/// Sets a header.
fn put(headers: &mut HeaderMap, name: &str, value: &str) {
    set_header(headers, name, &value.into());
}

fn resp(status: u16, headers: HeaderMap, body: Bytes) -> Resp {
    Resp {
        status,
        reason: None,
        headers,
        body: body.into(),
    }
}

/// The file, at `start`; it is sent as it is read, not loaded first.
async fn open(path: &Path, start: u64) -> std::io::Result<tokio::fs::File> {
    let mut file = tokio::fs::File::open(path).await?;
    if start > 0 {
        file.seek(SeekFrom::Start(start)).await?;
    }
    Ok(file)
}

/// serve-static's directory listener: a 301 to the slash form, or a miss.
fn redirect(assets: &Assets, parts: &Parts, slash: bool, headers: HeaderMap) -> Option<Resp> {
    if slash || !assets.options.redirect {
        return None;
    }
    let path = parts.uri.path();
    let query = parts.uri.query().map_or(String::new(), |q| format!("?{q}"));
    // Leading slashes collapse into one.
    let location = encode_url(&format!("/{}/{query}", path.trim_matches('/')));
    let doc = format!(
        "<!DOCTYPE html>\n<html lang=\"en\">\n<head>\n<meta charset=\"utf-8\">\n<title>Redirecting</title>\n</head>\n<body>\n<pre>Redirecting to {}</pre>\n</body>\n</html>\n",
        escape_html(&location)
    );
    let mut out = headers;
    put(&mut out, "Content-Type", "text/html; charset=UTF-8");
    put(&mut out, "Content-Security-Policy", "default-src 'none'");
    put(&mut out, "X-Content-Type-Options", "nosniff");
    put(&mut out, "Location", &location);
    out.insert("content-length", HeaderValue::from(doc.len()));
    let head = parts.method == Method::HEAD;
    Some(resp(301, out, if head { Bytes::new() } else { doc.into() }))
}

fn is_dotfile(name: &str) -> bool {
    name.len() > 1 && name.starts_with('.')
}

/// `path.extname(path) !== ''`
fn has_ext(path: &Path) -> bool {
    let name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or_default();
    name.rfind('.').is_some_and(|i| i > 0 && i < name.len() - 1)
}
