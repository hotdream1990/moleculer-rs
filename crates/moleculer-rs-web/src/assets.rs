// Static files, as moleculer-web's `settings.assets` served by serve-static 2 and send 1.
// Any failure is a miss, so the request goes on to the 404 answer like serve-static's `next`.

use std::{
    fs::Metadata,
    io::SeekFrom,
    path::{Component, Path, PathBuf},
    time::{Duration, UNIX_EPOCH},
};

use bytes::Bytes;
use hyper::{HeaderMap, Method, header::HeaderValue, http::request::Parts};
use moleculer_rs_core::Error;
use tokio::io::AsyncSeekExt;

use crate::{
    Compression,
    compress::{self, Coding},
    mime::content_type,
    query::decode_strict,
    response::{Body, Resp, set_header},
    static_http::{
        Ranges, encode_url, escape_html, http_date, is_fresh, parse_range, precondition_failed,
        range_fresh,
    },
};

use crate::callback::Callback;

/// serve-static's `setHeaders(res, path, stat)`: sets headers before the defaults are added.
pub type SetHeaders = Callback<dyn Fn(&mut HeaderMap, &Path, &Metadata) + Send + Sync>;

/// What a `before_serve` hook returns: a boxed future that may borrow the file's data.
pub type ServeFuture<'a, T> = std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;

/// What `before_serve` is told about the file a request is about to get.
#[derive(Debug, Clone, Copy)]
#[non_exhaustive]
pub struct AssetServe<'a> {
    /// The request.
    pub parts: &'a Parts,
    /// The file on disk, as resolved from the URL (an index file or an extension is included).
    pub path: &'a Path,
    /// Its size, time and kind.
    pub metadata: &'a Metadata,
}

/// Called with the file of a request before anything of it is sent: a `GET`, a `HEAD`, a `Range` or a
/// conditional request alike. An `Err` answers the request with that error, through the gateway's
/// error handling; on `Ok` the file is served. See [`AssetsOptions::before_serve`].
pub type BeforeServe =
    Callback<dyn for<'a> Fn(AssetServe<'a>) -> ServeFuture<'a, Result<(), Error>> + Send + Sync>;

/// What send does with a file or folder that starts with a dot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Dotfiles {
    /// Serve it.
    Allow,
    /// Answer 403, which moleculer-web turns into its 404.
    Deny,
    /// Pretend it does not exist. Default.
    #[default]
    Ignore,
}

const MAX_AGE_LIMIT: Duration = Duration::from_secs(60 * 60 * 24 * 365);

/// Options of serve-static and send.
///
/// Build it with `AssetsOptions::default()` and the setters; the type is `#[non_exhaustive]`.
///
/// ```
/// use std::time::Duration;
/// use moleculer_rs_web::{AssetsOptions, Dotfiles};
///
/// let options = AssetsOptions::default()
///     .max_age(Duration::from_secs(3600))
///     .extensions(["html"])
///     .dotfiles(Dotfiles::Deny);
/// ```
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct AssetsOptions {
    /// `Cache-Control` max-age. Default: none.
    pub max_age: Duration,
    /// Files to serve for a folder. Default: `index.html`.
    pub index: Vec<String>,
    /// Extensions to try when the file is not found.
    pub extensions: Vec<String>,
    /// Files and folders that start with a dot. Default: `Ignore`.
    pub dotfiles: Dotfiles,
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
    /// On a miss, go on to the 404 answer (default). When false, a method other than GET and
    /// HEAD gets a 405.
    pub fallthrough: bool,
    /// Compression of the files, over [`Settings::compression`](crate::Settings). When on, a
    /// `name.br` or `name.gz` file next to `name`, not older than it, is sent to a client that
    /// accepts it instead of compressing `name` for each request.
    pub compression: Option<Compression>,
    /// Called for each file before the default headers are added.
    pub set_headers: Option<SetHeaders>,
    /// Called for each file before it is served, and may refuse it. Not in serve-static.
    pub before_serve: Option<BeforeServe>,
}

impl AssetsOptions {
    /// Sets the `Cache-Control` max-age. Default: none.
    #[must_use]
    pub fn max_age(mut self, max_age: Duration) -> Self {
        self.max_age = max_age;
        self
    }

    /// Sets the files to serve for a folder. Default: `index.html`.
    #[must_use]
    pub fn index<I: IntoIterator<Item = S>, S: Into<String>>(mut self, files: I) -> Self {
        self.index = files.into_iter().map(Into::into).collect();
        self
    }

    /// Sets the extensions to try when the file is not found. Default: none.
    #[must_use]
    pub fn extensions<I: IntoIterator<Item = S>, S: Into<String>>(mut self, extensions: I) -> Self {
        self.extensions = extensions.into_iter().map(Into::into).collect();
        self
    }

    /// Sets what happens to files and folders that start with a dot. Default: [`Dotfiles::Ignore`].
    #[must_use]
    pub fn dotfiles(mut self, dotfiles: Dotfiles) -> Self {
        self.dotfiles = dotfiles;
        self
    }

    /// Sets [`compression`](Self::compression). Default: the gateway's.
    #[must_use]
    pub fn compression(mut self, compression: Compression) -> Self {
        self.compression = Some(compression);
        self
    }

    /// Sets whether `ETag` is sent. Default: true.
    #[must_use]
    pub fn etag(mut self, on: bool) -> Self {
        self.etag = on;
        self
    }

    /// Sets whether `Last-Modified` is sent. Default: true.
    #[must_use]
    pub fn last_modified(mut self, on: bool) -> Self {
        self.last_modified = on;
        self
    }

    /// Sets whether `Cache-Control` is sent. Default: true.
    #[must_use]
    pub fn cache_control(mut self, on: bool) -> Self {
        self.cache_control = on;
        self
    }

    /// Sets whether `immutable` is added to `Cache-Control`. Default: false.
    #[must_use]
    pub fn immutable(mut self, on: bool) -> Self {
        self.immutable = on;
        self
    }

    /// Sets whether `Range` requests are answered. Default: true.
    #[must_use]
    pub fn accept_ranges(mut self, on: bool) -> Self {
        self.accept_ranges = on;
        self
    }

    /// Sets whether a folder is redirected to its slash form. Default: true.
    #[must_use]
    pub fn redirect(mut self, on: bool) -> Self {
        self.redirect = on;
        self
    }

    /// Sets whether a miss goes on to the 404 answer; when false, a method other than GET and
    /// HEAD gets a 405. Default: true.
    #[must_use]
    pub fn fallthrough(mut self, on: bool) -> Self {
        self.fallthrough = on;
        self
    }

    /// Sets the hook that is called for each file before the default headers are added.
    /// Default: none.
    #[must_use]
    pub fn set_headers<F>(mut self, hook: F) -> Self
    where
        F: Fn(&mut HeaderMap, &Path, &Metadata) + Send + Sync + 'static,
    {
        self.set_headers = Some(Callback::new(std::sync::Arc::new(hook)));
        self
    }

    /// Sets the hook that runs for each file before it is served; an `Err` answers the request with
    /// that error instead. Use it to hide files (answer a 404), to check a quota (answer a 403) or
    /// to count what is served: the hook can await a database or any other call.
    ///
    /// ```
    /// use moleculer_rs_web::{AssetsOptions, errors::not_found};
    ///
    /// // A file that is still being uploaded answers like one that does not exist.
    /// let options = AssetsOptions::default().before_serve(|serve| {
    ///     Box::pin(async move {
    ///         match serve.path.extension().is_some_and(|e| e == "upload") {
    ///             true => Err(not_found(None, None)),
    ///             false => Ok(()),
    ///         }
    ///     })
    /// });
    /// ```
    #[must_use]
    pub fn before_serve<F>(mut self, hook: F) -> Self
    where
        F: for<'a> Fn(AssetServe<'a>) -> ServeFuture<'a, Result<(), Error>> + Send + Sync + 'static,
    {
        self.before_serve = Some(Callback::new(std::sync::Arc::new(hook)));
        self
    }
}

impl Default for AssetsOptions {
    fn default() -> Self {
        Self {
            max_age: Duration::ZERO,
            index: vec!["index.html".into()],
            extensions: Vec::new(),
            dotfiles: Dotfiles::Ignore,
            etag: true,
            last_modified: true,
            cache_control: true,
            immutable: false,
            accept_ranges: true,
            redirect: true,
            fallthrough: true,
            compression: None,
            set_headers: None,
            before_serve: None,
        }
    }
}

/// moleculer-web's `settings.assets`: `{ folder, options }`.
///
/// Build it with [`Assets::new`] and the setters; the type is `#[non_exhaustive]`.
#[derive(Debug, Clone)]
#[non_exhaustive]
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

    /// Sets the options. Default: [`AssetsOptions::default`].
    #[must_use]
    pub fn options(mut self, options: AssetsOptions) -> Self {
        self.options = options;
        self
    }

    /// Sets the [`before_serve`](AssetsOptions::before_serve) hook.
    #[must_use]
    pub fn before_serve<F>(mut self, hook: F) -> Self
    where
        F: for<'a> Fn(AssetServe<'a>) -> ServeFuture<'a, Result<(), Error>> + Send + Sync + 'static,
    {
        self.options = self.options.before_serve(hook);
        self
    }
}

struct Found {
    path: PathBuf,
    meta: Metadata,
}

/// The result of looking a request up in the folder.
pub(crate) enum Served {
    /// The answer.
    Hit(Resp),
    /// No answer; the headers to keep on the 404, as send had already set them.
    Miss(HeaderMap),
    /// `before_serve` refused the file: answer with this error, keeping these headers.
    Refused(Error, HeaderMap),
}

/// Serves the request from the folder. A miss gives back the headers: moleculer-web sends its
/// 404 with the headers send had set (`Accept-Ranges`, `ETag`, ... and `Content-Range` of a 416).
///
/// `route` is the path of the route that matched but did not answer: moleculer-web cuts it off the
/// URL before serve-static sees it, so `/api/app.css` serves `app.css` of the folder.
pub(crate) async fn serve(
    assets: &Assets,
    parts: &Parts,
    headers: HeaderMap,
    route: Option<&str>,
    compression: Option<Compression>,
) -> Served {
    let opts = &assets.options;
    if parts.method != Method::GET && parts.method != Method::HEAD {
        if opts.fallthrough {
            return Served::Miss(headers);
        }
        let mut out = headers;
        put(&mut out, "Allow", "GET, HEAD");
        out.insert("content-length", HeaderValue::from(0));
        return Served::Hit(resp(405, out, Bytes::new()));
    }
    let path = served_path(parts, route);
    let slash = path.ends_with('/');
    match locate(assets, &path).await {
        Some(Located::File(found)) => {
            if let Some(hook) = &opts.before_serve {
                let info = AssetServe {
                    parts,
                    path: &found.path,
                    metadata: &found.meta,
                };
                if let Err(err) = (hook.0)(info).await {
                    return Served::Refused(err, headers);
                }
            }
            let sidecars = compression.is_some_and(|c| c.enabled);
            match send(opts, parts, headers, found, sidecars).await {
                Ok(resp) => Served::Hit(resp),
                Err(out) => Served::Miss(out),
            }
        }
        Some(Located::Dir) => match redirect(assets, parts, slash, headers) {
            Ok(resp) => Served::Hit(resp),
            Err(out) => Served::Miss(out),
        },
        None => Served::Miss(headers),
    }
}

enum Located {
    File(Found),
    Dir,
}

/// The path serve-static is given for a request.
fn served_path(parts: &Parts, route: Option<&str>) -> String {
    let original = parts.uri.path();
    let Some(route) = route else {
        return original.to_owned();
    };
    let full = parts.uri.path_and_query().map_or(original, |p| p.as_str());
    let rest = full.get(route.len()..).unwrap_or_default();
    let url = match rest.starts_with('/') {
        true => rest.to_owned(),
        false => format!("/{rest}"),
    };
    let path = url.split('?').next().unwrap_or_default();
    // serve-static makes a folder at the mount point redirect to its slash form.
    match path == "/" && !original.ends_with('/') {
        true => String::new(),
        false => path.to_owned(),
    }
}

/// Finds the file of the request, as send does; `None` is a miss.
async fn locate(assets: &Assets, raw: &str) -> Option<Located> {
    let decoded = decode_strict(raw)?;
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
    // On Windows `\`, `C:` and `\\?\` make `join` leave the folder: a name that is more than
    // one plain component is a miss on every platform.
    let leaves = |n: &&str| {
        n.contains(['\\', ':'])
            || Path::new(n)
                .components()
                .any(|c| !matches!(c, Component::Normal(_)))
    };
    // `deny` answers 403 and `ignore` 404; moleculer-web sends its 404 for both.
    if names.iter().any(leaves)
        || (opts.dotfiles != Dotfiles::Allow && names.iter().any(|n| is_dotfile(n)))
    {
        return None;
    }
    let root = std::path::absolute(&assets.folder).ok()?;
    let path = names.iter().fold(root, |p, n| p.join(n));
    let slash = raw.ends_with('/');
    if slash && !opts.index.is_empty() {
        for index in &opts.index {
            if let Some(found) = stat_file(&path.join(index)).await {
                return Some(Located::File(found));
            }
        }
        return None;
    }
    match tokio::fs::metadata(&path).await {
        Ok(meta) if meta.is_dir() => Some(Located::Dir),
        Ok(_) if slash => None,
        Ok(meta) => Found::of(path, meta).map(Located::File),
        Err(_) if slash || has_ext(&path) => None,
        Err(_) => {
            for ext in &opts.extensions {
                let mut with = path.clone().into_os_string();
                with.push(format!(".{ext}"));
                if let Some(found) = stat_file(Path::new(&with)).await {
                    return Some(Located::File(found));
                }
            }
            None
        }
    }
}

async fn stat_file(path: &Path) -> Option<Found> {
    let meta = tokio::fs::metadata(path).await.ok()?;
    Found::of(path.to_owned(), meta)
}

impl Found {
    fn of(path: PathBuf, meta: Metadata) -> Option<Self> {
        meta.is_file().then_some(Self { path, meta })
    }
}

/// `send`: headers, conditional and range handling, then the bytes. An `Err` is a miss that
/// keeps the headers set so far (a 412 or 416 in send, a 404 in moleculer-web).
async fn send(
    opts: &AssetsOptions,
    parts: &Parts,
    mut out: HeaderMap,
    mut file: Found,
    sidecars: bool,
) -> Result<Resp, HeaderMap> {
    let req = &parts.headers;
    let get = |name: &str| req.get(name).and_then(|v| v.to_str().ok());
    // The type is that of the file asked for, also when a compressed copy of it is sent.
    let ext = file
        .path
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or_default()
        .to_ascii_lowercase();
    let mut encoded = None;
    if sidecars
        && req.get("range").is_none()
        && !out.contains_key("content-encoding")
        && let Some((copy, coding)) = sidecar(&file, req).await
    {
        (file, encoded) = (copy, Some(coding));
    }
    let len = file.meta.len();
    // Node rounds file times to the nearest millisecond (`fs.Stats.mtime`).
    let nanos = file
        .meta
        .modified()
        .unwrap_or(UNIX_EPOCH)
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let millis = (nanos + 500_000) / 1_000_000;
    let etag = format!("W/\"{len:x}-{millis:x}\"");
    let modified = http_date(millis as u64 / 1000);
    if let Some(set) = &opts.set_headers {
        (set.0)(&mut out, &file.path, &file.meta);
    }
    if let Some(coding) = encoded {
        put(&mut out, "Content-Encoding", coding.name());
        compress::vary(&mut out);
    }
    if opts.accept_ranges && encoded.is_none() {
        put_default(&mut out, "Accept-Ranges", "bytes");
    }
    if opts.cache_control {
        let max_age = opts.max_age.min(MAX_AGE_LIMIT).as_secs();
        let immutable = if opts.immutable { ", immutable" } else { "" };
        put_default(
            &mut out,
            "Cache-Control",
            &format!("public, max-age={max_age}{immutable}"),
        );
    }
    if opts.last_modified {
        put_default(&mut out, "Last-Modified", &modified);
    }
    if opts.etag {
        put_default(&mut out, "ETag", &etag);
    }
    put_default(&mut out, "Content-Type", content_type(&ext));
    // The validators are what the response carries, `setHeaders` included.
    let sent = |name: &str| {
        out.get(name)
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned)
    };
    let (has_etag, has_modified) = (sent("etag"), sent("last-modified"));
    let (has_etag, has_modified) = (has_etag.as_deref(), has_modified.as_deref());
    // moleculer-web's 404 replaces the Content-Type.
    let miss = |mut out: HeaderMap| {
        out.remove("content-type");
        Err(out)
    };
    if precondition_failed(
        get("if-match"),
        get("if-unmodified-since"),
        has_etag,
        has_modified,
    ) {
        return miss(out);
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
        return Ok(resp(304, out, Bytes::new()));
    }
    let (mut status, mut start, mut size) = (200, 0, len);
    let ranged = get("range").is_some_and(|r| r.trim_start_matches(' ').starts_with("bytes="));
    if opts.accept_ranges && ranged && range_fresh(get("if-range"), has_etag, has_modified) {
        match parse_range(get("range").unwrap_or_default(), len) {
            Ranges::Unsatisfiable => {
                put(&mut out, "Content-Range", &format!("bytes */{len}"));
                return miss(out);
            }
            Ranges::One(s, e) => {
                status = 206;
                put(&mut out, "Content-Range", &format!("bytes {s}-{e}/{len}"));
                (start, size) = (s, e - s + 1);
            }
            Ranges::Other => {}
        }
    }
    out.insert("content-length", HeaderValue::from(size));
    if parts.method == Method::HEAD {
        return Ok(resp(status, out, Bytes::new()));
    }
    match open(&file.path, start).await {
        Ok(body) => Ok(Resp {
            status,
            reason: None,
            headers: out,
            body: Body::File(body, size),
        }),
        Err(_) => miss(out),
    }
}

/// The `.br` or `.gz` copy of a file for a client that accepts it.
async fn sidecar(file: &Found, req: &HeaderMap) -> Option<(Found, Coding)> {
    for coding in compress::accepted(req) {
        let suffix = match coding {
            Coding::Br => "br",
            Coding::Gzip => "gz",
            Coding::Deflate => continue,
        };
        let mut name = file.path.clone().into_os_string();
        name.push(format!(".{suffix}"));
        let Some(copy) = stat_file(Path::new(&name)).await else {
            continue;
        };
        // An older copy is of an earlier version of the file.
        if copy.meta.modified().ok()? >= file.meta.modified().ok()? {
            return Some((copy, coding));
        }
    }
    None
}

/// Sets a header.
fn put(headers: &mut HeaderMap, name: &str, value: &str) {
    set_header(headers, name, &value.into());
}

/// Sets a header unless the response has it already, as send does.
fn put_default(headers: &mut HeaderMap, name: &str, value: &str) {
    if !headers.contains_key(name) {
        put(headers, name, value);
    }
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
fn redirect(
    assets: &Assets,
    parts: &Parts,
    slash: bool,
    headers: HeaderMap,
) -> Result<Resp, HeaderMap> {
    if slash || !assets.options.redirect {
        return Err(headers);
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
    Ok(resp(301, out, if head { Bytes::new() } else { doc.into() }))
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
