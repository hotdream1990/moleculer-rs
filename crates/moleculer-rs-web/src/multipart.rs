// Ported from moleculer-web src/alias.js `multipartHandler`, with @fastify/busboy's rules for
// parts and limits. Each file goes to the action as a stream while it is read.

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    task::Poll,
    time::Instant,
};

use bytes::Bytes;
use http_body_util::{BodyDataStream, BodyExt, Limited};
use hyper::{
    HeaderMap,
    header::{CONTENT_LENGTH, CONTENT_TYPE},
};
use moleculer_rs_core::{
    CallOptions, Chunk, Context, Error, Map, Stream, StreamSender, Value, json,
};
use multer::{Field, Multipart};
use percent_encoding::percent_decode_str;
use tokio::task::{JoinError, JoinSet};

use crate::{
    callback::Callback,
    errors::{body_error, call_error, client_error, payload_too_large, plain_error, type_error},
    request_body::RequestBody,
    upload::STREAM_CAPACITY,
};

const FIELD_SIZE: usize = 1024 * 1024;
/// What an unset limit of `BusboyLimits` is: busboy and moleculer-web leave these unlimited, but
/// a gateway open to the network should not take any amount of files, fields and bytes.
const MAX_FILES: usize = 10;
const MAX_FIELDS: usize = 100;
const MAX_PARTS: usize = 200;
const MAX_FILE_SIZE: u64 = 10 * 1024 * 1024;
/// busboy's default `headerPairs`.
const HEADER_PAIRS: usize = 2000;
/// busboy's default `fieldNameSize`, for urlencoded forms.
const FIELD_NAME_SIZE: usize = 100;

/// Limits of a multipart request, as busboy's `limits`, and `body_size`, which busboy has not.
/// Behaviour change: busboy leaves `files`, `fields`, `parts` and `file_size` unlimited when unset,
/// here they default to 10, 100, 200 and 10 MiB. Set `usize::MAX` (`u64::MAX` for `file_size`) to
/// lift one.
///
/// Build it with `BusboyLimits::default()` and the setters; the type is `#[non_exhaustive]`.
///
/// ```
/// use moleculer_rs_web::{BusboyConfig, BusboyLimits};
///
/// // At most 3 files of 5 MiB each; the other limits keep their defaults.
/// let limits = BusboyLimits::default().files(3).file_size(5 * 1024 * 1024);
/// let config = BusboyConfig::default().limits(limits);
/// ```
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct BusboyLimits {
    /// Most files; more are skipped. Default 10.
    pub files: Option<usize>,
    /// Most non-file fields; more are skipped. Default 100.
    pub fields: Option<usize>,
    /// Most parts, files and fields together; more are skipped. Default 200.
    pub parts: Option<usize>,
    /// Bytes of one file; more fails the request with 413. Default 10 MiB.
    pub file_size: Option<u64>,
    /// Bytes of the whole request body, files, fields and boundaries together; more fails the
    /// request with 413 and the files being read fail with it. A `Content-Length` over the limit
    /// is refused before any of the body is read. Default: no limit besides the others.
    pub body_size: Option<u64>,
    /// Bytes of one field value; more is cut off. Default 1 MiB.
    pub field_size: Option<usize>,
    /// Bytes of a field name in an urlencoded form; more is cut off. Default 100. As in
    /// busboy, multipart field names are not cut.
    pub field_name_size: Option<usize>,
    /// Headers read per part; later ones are ignored. Default 2000. The form parser takes at most
    /// 32 headers in a part, and a part with more fails the request.
    pub header_pairs: Option<usize>,
}

/// `onPartsLimit`, `onFilesLimit`, `onFieldsLimit`: called once, when the limit is first
/// exceeded. Returning an error fails the request with it, as `busboy.emit("error", err)` does.
pub type LimitHook = Callback<dyn Fn() -> Option<Error> + Send + Sync>;

/// `onFileSizeLimit`: called with `fieldname`, `filename`, `encoding` and `mimetype` of the file
/// that went over `fileSize`. Returning an error fails the request with it instead of the 413.
pub type FileSizeHook = Callback<dyn Fn(&Map<String, Value>) -> Option<Error> + Send + Sync>;

impl BusboyLimits {
    /// Sets the most files; more are skipped. Default: 10.
    #[must_use]
    pub fn files(mut self, count: usize) -> Self {
        self.files = Some(count);
        self
    }

    /// Sets the most non-file fields; more are skipped. Default: 100.
    #[must_use]
    pub fn fields(mut self, count: usize) -> Self {
        self.fields = Some(count);
        self
    }

    /// Sets the most parts, files and fields together; more are skipped. Default: 200.
    #[must_use]
    pub fn parts(mut self, count: usize) -> Self {
        self.parts = Some(count);
        self
    }

    /// Sets the bytes of one file; more fails the request with 413. Default: 10 MiB.
    #[must_use]
    pub fn file_size(mut self, bytes: u64) -> Self {
        self.file_size = Some(bytes);
        self
    }

    /// Sets the bytes of the whole request body; more fails the request with 413. Default: no
    /// limit besides the others.
    #[must_use]
    pub fn body_size(mut self, bytes: u64) -> Self {
        self.body_size = Some(bytes);
        self
    }

    /// Sets the bytes of one field value; more is cut off. Default: 1 MiB.
    #[must_use]
    pub fn field_size(mut self, bytes: usize) -> Self {
        self.field_size = Some(bytes);
        self
    }

    /// Sets the bytes of a field name in an urlencoded form; more is cut off. Default: 100.
    #[must_use]
    pub fn field_name_size(mut self, bytes: usize) -> Self {
        self.field_name_size = Some(bytes);
        self
    }

    /// Sets the headers read per part; later ones are ignored. Default: 2000.
    #[must_use]
    pub fn header_pairs(mut self, count: usize) -> Self {
        self.header_pairs = Some(count);
        self
    }
}

/// moleculer-web's `busboyConfig`.
///
/// Build it with `BusboyConfig::default()` and the setters; the type is `#[non_exhaustive]`.
///
/// ```
/// use moleculer_rs_web::{BusboyConfig, BusboyLimits, errors::payload_too_large};
///
/// // Refuse a form with too many files, and accept a request with none.
/// let config = BusboyConfig::default()
///     .limits(BusboyLimits::default().files(2))
///     .on_files_limit(|| Some(payload_too_large(None)))
///     .empty(true);
/// ```
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct BusboyConfig {
    /// `onPartsLimit`.
    pub on_parts_limit: Option<LimitHook>,
    /// `onFilesLimit`.
    pub on_files_limit: Option<LimitHook>,
    /// `onFieldsLimit`.
    pub on_fields_limit: Option<LimitHook>,
    /// `onFileSizeLimit`.
    pub on_file_size_limit: Option<FileSizeHook>,
    /// Limits.
    pub limits: BusboyLimits,
    /// Accept a request without files.
    pub empty: bool,
}

impl BusboyConfig {
    /// Sets `onPartsLimit`, called once when the parts limit is first exceeded; returning an
    /// error fails the request with it. Default: none, the extra parts are skipped.
    #[must_use]
    pub fn on_parts_limit<F>(mut self, hook: F) -> Self
    where
        F: Fn() -> Option<Error> + Send + Sync + 'static,
    {
        self.on_parts_limit = Some(Callback::new(Arc::new(hook)));
        self
    }

    /// Sets `onFilesLimit`, called once when the files limit is first exceeded; returning an
    /// error fails the request with it. Default: none, the extra files are skipped.
    #[must_use]
    pub fn on_files_limit<F>(mut self, hook: F) -> Self
    where
        F: Fn() -> Option<Error> + Send + Sync + 'static,
    {
        self.on_files_limit = Some(Callback::new(Arc::new(hook)));
        self
    }

    /// Sets `onFieldsLimit`, called once when the fields limit is first exceeded; returning an
    /// error fails the request with it. Default: none, the extra fields are skipped.
    #[must_use]
    pub fn on_fields_limit<F>(mut self, hook: F) -> Self
    where
        F: Fn() -> Option<Error> + Send + Sync + 'static,
    {
        self.on_fields_limit = Some(Callback::new(Arc::new(hook)));
        self
    }

    /// Sets `onFileSizeLimit`, called with `fieldname`, `filename`, `encoding` and `mimetype` of
    /// the file that went over `file_size`; returning an error fails the request with it instead
    /// of the 413. Default: none.
    #[must_use]
    pub fn on_file_size_limit<F>(mut self, hook: F) -> Self
    where
        F: Fn(&Map<String, Value>) -> Option<Error> + Send + Sync + 'static,
    {
        self.on_file_size_limit = Some(Callback::new(Arc::new(hook)));
        self
    }

    /// Sets the limits. Default: [`BusboyLimits::default`].
    #[must_use]
    pub fn limits(mut self, limits: BusboyLimits) -> Self {
        self.limits = limits;
        self
    }

    /// Sets whether a request without files is accepted. Default: false.
    #[must_use]
    pub fn empty(mut self, on: bool) -> Self {
        self.empty = on;
        self
    }

    /// This config over `base`, as the `defaultsDeep` of moleculer-web: what is set here wins.
    /// An `empty` set on either side counts.
    pub(crate) fn over(&self, base: &Self) -> Self {
        let (own, all) = (&self.limits, &base.limits);
        Self {
            on_parts_limit: self
                .on_parts_limit
                .clone()
                .or_else(|| base.on_parts_limit.clone()),
            on_files_limit: self
                .on_files_limit
                .clone()
                .or_else(|| base.on_files_limit.clone()),
            on_fields_limit: self
                .on_fields_limit
                .clone()
                .or_else(|| base.on_fields_limit.clone()),
            on_file_size_limit: self
                .on_file_size_limit
                .clone()
                .or_else(|| base.on_file_size_limit.clone()),
            limits: BusboyLimits {
                files: own.files.or(all.files),
                fields: own.fields.or(all.fields),
                parts: own.parts.or(all.parts),
                file_size: own.file_size.or(all.file_size),
                body_size: own.body_size.or(all.body_size),
                field_size: own.field_size.or(all.field_size),
                field_name_size: own.field_name_size.or(all.field_name_size),
                header_pairs: own.header_pairs.or(all.header_pairs),
            },
            empty: self.empty || base.empty,
        }
    }
}

/// What a multipart call needs from the route.
pub(crate) struct Upload<'a> {
    pub ctx: &'a Context,
    pub action: &'a str,
    pub defined: bool,
    pub params: &'a Map<String, Value>,
    pub opts: &'a CallOptions,
    pub config: &'a BusboyConfig,
}

type Done = Result<(usize, Result<Value, Error>), JoinError>;

/// Largest urlencoded form read for a multipart alias, and most bytes of multipart fields kept;
/// busboy cuts each value at `fieldSize` instead, so this only bounds memory.
const FORM_LIMIT: usize = 16 * 1024 * 1024;

/// The error of a body that is not fully received by `requestTimeout`.
#[derive(Debug)]
struct TimedOut;

impl std::fmt::Display for TimedOut {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Request Timeout")
    }
}

impl std::error::Error for TimedOut {}

/// The error of a body that is over `body_size`.
#[derive(Debug)]
struct BodyTooLarge;

impl std::fmt::Display for BodyTooLarge {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Payload too large")
    }
}

impl std::error::Error for BodyTooLarge {}

/// The error of a part whose header never ends.
#[derive(Debug)]
struct HeaderTooLong;

impl std::fmt::Display for HeaderTooLong {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Malformed part header")
    }
}

impl std::error::Error for HeaderTooLong {}

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Most bytes read between two parts: the end of a boundary line and the headers of the next
/// part (busboy reads at most 80 KiB of headers). Multer keeps all of them in memory.
const HEADER_LIMIT: usize = 256 * 1024;

/// Counts what the form parser reads while it looks for the headers of a part.
#[derive(Default)]
struct HeaderGate {
    on: AtomicBool,
    read: AtomicUsize,
}

impl HeaderGate {
    fn watch(&self) {
        self.read.store(0, Ordering::Relaxed);
        self.on.store(true, Ordering::Relaxed);
    }

    fn unwatch(&self) {
        self.on.store(false, Ordering::Relaxed);
    }

    fn over(&self, chunk: usize) -> bool {
        self.on.load(Ordering::Relaxed)
            && self
                .read
                .fetch_add(chunk, Ordering::Relaxed)
                .saturating_add(chunk)
                > HEADER_LIMIT
    }
}

/// The body's data, failing with `TimedOut` once `deadline` passes, with `HeaderTooLong` when the
/// gate is watching and more than `HEADER_LIMIT` bytes arrive, and with `BodyTooLarge` when more
/// than `max` bytes arrive.
fn data_stream(
    body: RequestBody,
    deadline: Option<Instant>,
    gate: Arc<HeaderGate>,
    max: u64,
) -> impl futures_util::Stream<Item = Result<Bytes, BoxError>> {
    use futures_util::StreamExt;
    let watched = gate.clone();
    let mut chunks = Box::pin(futures_util::stream::unfold(
        (BodyDataStream::new(body), 0u64),
        move |(mut data, mut read)| {
            let gate = gate.clone();
            async move {
                let next = match deadline {
                    Some(at) => match tokio::time::timeout_at(at.into(), data.next()).await {
                        Ok(next) => next,
                        Err(_) => {
                            return Some((Err(Box::new(TimedOut) as BoxError), (data, read)));
                        }
                    },
                    None => data.next().await,
                };
                let item = match next? {
                    Ok(chunk) if read.saturating_add(chunk.len() as u64) > max => {
                        Err(Box::new(BodyTooLarge) as BoxError)
                    }
                    Ok(chunk) if gate.over(chunk.len()) => Err(Box::new(HeaderTooLong) as BoxError),
                    other => other.map_err(|e| Box::new(e) as BoxError),
                };
                if let Ok(chunk) = &item {
                    read += chunk.len() as u64;
                }
                Some((item, (data, read)))
            }
        },
    ));
    // While the gate is watching, one chunk per poll: the form parser takes all that is ready
    // before it looks at any of it, and only a header not found by then may count against
    // `HEADER_LIMIT`.
    let mut held = false;
    futures_util::stream::poll_fn(move |cx| {
        if std::mem::take(&mut held) && watched.on.load(Ordering::Relaxed) {
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        let next = chunks.poll_next_unpin(cx);
        held = next.is_ready();
        next
    })
}

/// Reads the form, calls the action for each file; the data to answer with. The whole request
/// must be received by `deadline` (`requestTimeout`).
pub(crate) async fn handle(
    up: Upload<'_>,
    headers: &HeaderMap,
    body: Option<RequestBody>,
    deadline: Option<Instant>,
) -> Result<Value, Error> {
    let mut run = Run::default();
    let answer = run.read(&up, headers, body, deadline).await;
    if answer.is_err() {
        // The calls already made end by themselves: dropping them would abort the actions
        // before they see that their stream failed.
        run.calls.detach_all();
    }
    answer
}

/// The sender of a file's stream. Dropping a sender ends its stream as a whole one, so a file
/// that is `cut` fails it instead.
struct FileSender {
    tx: StreamSender,
    cut: Option<Error>,
}

impl Drop for FileSender {
    fn drop(&mut self) {
        // Not awaited: an action that does not read must not hold up the answer.
        if let Some(err) = self.cut.take()
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            runtime.spawn(self.tx.clone().fail(err));
        }
    }
}

#[derive(Default)]
struct Run {
    calls: JoinSet<(usize, Result<Value, Error>)>,
    results: Vec<Option<Value>>,
    /// Non-file fields read so far.
    fields: Map<String, Value>,
    parts: usize,
    files: usize,
    field_count: usize,
    /// Bytes of the names and values of the fields kept.
    field_bytes: usize,
    has_field: bool,
    hit_parts: bool,
    hit_files: bool,
    hit_fields: bool,
}

/// What busboy reads from the headers of a part.
struct Part {
    name: Option<String>,
    filename: Option<String>,
    encoding: String,
    mime: String,
    charset: Option<String>,
}

impl Run {
    async fn read(
        &mut self,
        up: &Upload<'_>,
        headers: &HeaderMap,
        body: Option<RequestBody>,
        deadline: Option<Instant>,
    ) -> Result<Value, Error> {
        let max = up.config.limits.body_size.unwrap_or(u64::MAX);
        let announced = headers
            .get(CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.trim().parse::<u64>().ok());
        if announced.is_some_and(|n| n > max) {
            return Err(payload_too_large(None));
        }
        if is_urlencoded(headers) {
            // busboy reads urlencoded forms too; a route body parser may have read the body first.
            if let Some(body) = body {
                self.fields = url_fields(body, up.config, deadline, max).await?;
                self.has_field = !self.fields.is_empty();
            }
        } else {
            let boundary = boundary(headers)?;
            let body = body.ok_or_else(|| plain_error("Unexpected end of multipart data"))?;
            let gate = Arc::new(HeaderGate::default());
            let mut form = Multipart::new(data_stream(body, deadline, gate.clone(), max), boundary);
            loop {
                gate.watch();
                let next = form.next_field().await.map_err(parse_error)?;
                gate.unwatch();
                let Some(mut field) = next else { break };
                self.part(&mut field, up).await?;
                // What a part leaves unread is read here, not by the next `next_field`.
                while field.chunk().await.map_err(parse_error)?.is_some() {}
            }
        }
        if !up.config.empty && self.files == 0 {
            return Err(client_error("File missing in the request"));
        }
        if self.files == 0 && self.has_field {
            self.spawn(up, merged(&Map::new(), up.params, &self.fields), None);
        }
        while let Some(done) = self.calls.join_next().await {
            self.record(Some(done), up)?;
        }
        let mut data: Vec<Value> = std::mem::take(&mut self.results)
            .into_iter()
            .flatten()
            .collect();
        let single = self.files == 1 && up.config.limits.files == Some(1);
        Ok(match data.len() {
            1 if single => data.remove(0),
            _ => Value::Array(data),
        })
    }

    async fn part(&mut self, field: &mut Field<'_>, up: &Upload<'_>) -> Result<(), Error> {
        let limits = &up.config.limits;
        self.parts += 1;
        if self.parts > limits.parts.unwrap_or(MAX_PARTS) {
            return notify(&mut self.hit_parts, &up.config.on_parts_limit);
        }
        let pairs = limits.header_pairs.unwrap_or(HEADER_PAIRS);
        let Some(part) = Part::of(field, pairs) else {
            return Ok(());
        };
        if part.mime == "application/octet-stream" || part.filename.is_some() {
            if self.files >= limits.files.unwrap_or(MAX_FILES) {
                return notify(&mut self.hit_files, &up.config.on_files_limit);
            }
            self.files += 1;
            return self.file(field, part, up).await;
        }
        if self.field_count >= limits.fields.unwrap_or(MAX_FIELDS) {
            return notify(&mut self.hit_fields, &up.config.on_fields_limit);
        }
        self.field_count += 1;
        let max = limits.field_size.unwrap_or(FIELD_SIZE);
        let mut value = Vec::new();
        while let Some(chunk) = field.chunk().await.map_err(parse_error)? {
            value.extend_from_slice(&chunk[..chunk.len().min(max - value.len())]);
            if value.len() >= max {
                break;
            }
        }
        let name = part.name.unwrap_or_else(|| "undefined".into());
        // The fields are kept in memory until the request ends.
        self.field_bytes += name.len() + value.len();
        if self.field_bytes > FORM_LIMIT {
            return Err(payload_too_large(None));
        }
        // As on a JS object, assigning `__proto__` a string changes nothing.
        if name != "__proto__" {
            self.fields
                .insert(name, Value::String(decode(&value, part.charset.as_deref())));
        }
        self.has_field = true;
        Ok(())
    }

    async fn file(
        &mut self,
        field: &mut Field<'_>,
        part: Part,
        up: &Upload<'_>,
    ) -> Result<(), Error> {
        let (tx, stream) = Stream::channel(STREAM_CAPACITY, false);
        let mut head = Map::new();
        let mut put = |key: &str, value: Option<&String>| {
            if let Some(value) = value {
                head.insert(key.into(), Value::String(value.clone()));
            }
        };
        put("$fieldname", part.name.as_ref());
        put("$filename", part.filename.as_ref());
        put("$encoding", Some(&part.encoding));
        put("$mimetype", Some(&part.mime));
        self.spawn(up, merged(&head, up.params, &self.fields), Some(stream));
        // Cut until copied whole: the request may be dropped on the way.
        let mut file = FileSender {
            tx,
            cut: Some(Error::server("request aborted")),
        };
        let copied = self.copy_file(field, &part, &file.tx, up).await;
        file.cut = copied.as_ref().err().cloned();
        copied
    }

    async fn copy_file(
        &mut self,
        field: &mut Field<'_>,
        part: &Part,
        tx: &StreamSender,
        up: &Upload<'_>,
    ) -> Result<(), Error> {
        let max = up.config.limits.file_size.unwrap_or(MAX_FILE_SIZE);
        let mut size = 0u64;
        loop {
            let chunk = tokio::select! {
                chunk = field.chunk() => chunk,
                done = self.calls.join_next(), if !self.calls.is_empty() => {
                    self.record(done, up)?;
                    continue;
                }
            };
            let chunk = match chunk {
                Ok(Some(chunk)) => chunk,
                Ok(None) => return Ok(()),
                Err(err) => return Err(parse_error(err)),
            };
            size += chunk.len() as u64;
            let over = size > max;
            let keep = match over {
                true => chunk.len() - (size - max) as usize,
                false => chunk.len(),
            };
            self.send(tx, chunk.slice(..keep), up).await?;
            if over {
                let mut data = Map::new();
                data.insert("fieldname".into(), json!(part.name));
                data.insert("filename".into(), json!(part.filename));
                data.insert("encoding".into(), json!(part.encoding));
                data.insert("mimetype".into(), json!(part.mime));
                data.retain(|_, v| !v.is_null());
                let hooked = up
                    .config
                    .on_file_size_limit
                    .as_ref()
                    .and_then(|h| (h.0)(&data));
                return Err(hooked.unwrap_or_else(|| payload_too_large(Some(Value::Object(data)))));
            }
        }
    }

    /// Sends a chunk; a reader that is gone just drops the rest of the file.
    async fn send(
        &mut self,
        tx: &StreamSender,
        chunk: Bytes,
        up: &Upload<'_>,
    ) -> Result<(), Error> {
        let send = tx.send(Chunk::Bytes(chunk.to_vec()));
        tokio::pin!(send);
        loop {
            tokio::select! {
                _ = &mut send => return Ok(()),
                done = self.calls.join_next(), if !self.calls.is_empty() => self.record(done, up)?,
            }
        }
    }

    fn spawn(&mut self, up: &Upload<'_>, params: Map<String, Value>, stream: Option<Stream>) {
        let idx = self.results.len();
        self.results.push(None);
        let (ctx, action) = (up.ctx.clone(), up.action.to_owned());
        let mut opts = up.opts.clone();
        opts.stream = stream;
        self.calls.spawn(async move {
            let result = ctx.call_with(&action, Value::Object(params), opts).await;
            (idx, result)
        });
    }

    /// Keeps the answer of a call; the first failure ends the request.
    fn record(&mut self, done: Option<Done>, up: &Upload<'_>) -> Result<(), Error> {
        match done {
            Some(Ok((idx, Ok(value)))) => self.results[idx] = Some(value),
            Some(Ok((_, Err(err)))) => return Err(call_error(err, up.action, up.defined)),
            Some(Err(err)) => return Err(Error::server(err.to_string())),
            None => {}
        }
        Ok(())
    }
}

impl Part {
    /// The part's details from its first `pairs` headers, as busboy reads no more.
    fn of(field: &Field<'_>, pairs: usize) -> Option<Self> {
        // Header values are not always ASCII: browsers send names as they are, in UTF-8.
        let header = |name: &str| {
            let mut seen = field.headers().iter().take(pairs);
            seen.find(|(key, _)| key.as_str().eq_ignore_ascii_case(name))
                .map(|(_, v)| String::from_utf8_lossy(v.as_bytes()).into_owned())
        };
        // Parts without a `form-data` disposition are skipped.
        let disposition = header("content-disposition")?;
        let kind = disposition.split(';').next().unwrap_or_default().trim();
        if !kind.eq_ignore_ascii_case("form-data") {
            return None;
        }
        let ctype = header("content-type").unwrap_or_default();
        let mut parts = ctype.split(';');
        let mime = parts.next().unwrap_or_default().trim().to_ascii_lowercase();
        let charset = parts.find_map(|p| {
            let (k, v) = p.split_once('=')?;
            k.trim()
                .eq_ignore_ascii_case("charset")
                .then(|| v.trim().trim_matches('"').to_ascii_lowercase())
        });
        let basename = |name: &str| match name.rsplit(['/', '\\']).next() {
            Some("..") | Some(".") | None => String::new(),
            Some(base) => base.to_owned(),
        };
        Some(Self {
            name: field.name().map(str::to_owned),
            filename: field
                .file_name()
                .map(str::to_owned)
                .or_else(|| extended_filename(&disposition))
                .map(|name| basename(&name)),
            encoding: header("content-transfer-encoding")
                .map_or_else(|| "7bit".into(), |e| e.to_ascii_lowercase()),
            mime: if mime.is_empty() {
                "text/plain".into()
            } else {
                mime
            },
            charset,
        })
    }
}

/// The `filename*=UTF-8''%E4%B8%AD.txt` form (RFC 5987) of a file name, when it is the only one.
fn extended_filename(disposition: &str) -> Option<String> {
    let (_, rest) = disposition.split_once("filename*=")?;
    let value = rest.split(';').next()?.trim();
    let (charset, tail) = value.split_once('\'')?;
    let (_, encoded) = tail.split_once('\'')?;
    let bytes: Vec<u8> = percent_decode_str(encoded).collect();
    match charset.to_ascii_lowercase().as_str() {
        "utf-8" | "utf8" => Some(String::from_utf8_lossy(&bytes).into_owned()),
        "iso-8859-1" | "latin1" => Some(bytes.iter().map(|&b| char::from(b)).collect()),
        _ => None,
    }
}

/// `_.defaultsDeep(head, params, fields)` for flat maps: the first one to have a key wins. The
/// path and query params beat the fields, as they beat the body of every other parser.
fn merged(
    head: &Map<String, Value>,
    params: &Map<String, Value>,
    fields: &Map<String, Value>,
) -> Map<String, Value> {
    let mut out = head.clone();
    for (key, value) in params.iter().chain(fields) {
        out.entry(key.clone()).or_insert_with(|| value.clone());
    }
    out
}

fn is_urlencoded(headers: &HeaderMap) -> bool {
    headers
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|t| {
            t.trim_start()
                .to_ascii_lowercase()
                .starts_with("application/x-www-form-urlencoded")
        })
}

/// The fields of an urlencoded body as busboy reads them: names and values cut at
/// `fieldNameSize` and `fieldSize` before decoding, `+` and `%XX` decoded, the last value of
/// a repeated name kept, at most `fields` fields.
async fn url_fields(
    body: RequestBody,
    config: &BusboyConfig,
    deadline: Option<Instant>,
    max: u64,
) -> Result<Map<String, Value>, Error> {
    let limits = &config.limits;
    let read = Limited::new(
        body,
        FORM_LIMIT.min(usize::try_from(max).unwrap_or(usize::MAX)),
    )
    .collect();
    let read = match deadline {
        Some(at) => tokio::time::timeout_at(at.into(), read)
            .await
            .map_err(|_| body_error("Request Timeout", 408, "request.timeout"))?,
        None => read.await,
    };
    let bytes = read
        .map_err(
            |e| match e.downcast_ref::<http_body_util::LengthLimitError>() {
                Some(_) => payload_too_large(None),
                None => plain_error(&e.to_string()),
            },
        )?
        .to_bytes();
    let decode = |s: &str| {
        let s = s.replace('+', " ");
        percent_decode_str(&s).decode_utf8_lossy().into_owned()
    };
    let (name_max, value_max) = (
        limits.field_name_size.unwrap_or(FIELD_NAME_SIZE),
        limits.field_size.unwrap_or(FIELD_SIZE),
    );
    let cut =
        |raw: &[u8], max: usize| String::from_utf8_lossy(&raw[..raw.len().min(max)]).into_owned();
    let pairs = bytes.split(|&b| b == b'&').filter(|p| !p.is_empty());
    let max_fields = limits.fields.unwrap_or(MAX_FIELDS);
    if pairs.clone().nth(max_fields).is_some() {
        notify(&mut false, &config.on_fields_limit)?;
    }
    let mut fields = Map::new();
    for pair in pairs.take(max_fields) {
        let eq = pair.iter().position(|&b| b == b'=');
        let (key, value) = eq.map_or((pair, &[][..]), |i| (&pair[..i], &pair[i + 1..]));
        let value = Value::String(decode(&cut(value, value_max)));
        let name = decode(&cut(key, name_max));
        if name != "__proto__" {
            fields.insert(name, value);
        }
    }
    Ok(fields)
}

/// The multipart boundary, with busboy's errors for requests that are not multipart.
fn boundary(headers: &HeaderMap) -> Result<String, Error> {
    let ctype = headers
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .ok_or_else(|| type_error("Missing Content-Type-header."))?;
    if !ctype
        .trim_start()
        .to_ascii_lowercase()
        .starts_with("multipart/form-data")
    {
        return Err(plain_error("Unsupported Content-Type."));
    }
    multer::parse_boundary(ctype).map_err(|_| plain_error("Multipart: Boundary not found"))
}

/// Calls a limit hook the first time a limit is hit; its error fails the request.
fn notify(hit: &mut bool, hook: &Option<LimitHook>) -> Result<(), Error> {
    if std::mem::replace(hit, true) {
        return Ok(());
    }
    match hook.as_ref().and_then(|h| (h.0)()) {
        Some(err) => Err(err),
        None => Ok(()),
    }
}

fn parse_error(err: multer::Error) -> Error {
    if let multer::Error::StreamReadFailed(source) = &err {
        if source.is::<TimedOut>() {
            return body_error("Request Timeout", 408, "request.timeout");
        }
        if source.is::<HeaderTooLong>() {
            return plain_error("Malformed part header");
        }
        if source.is::<BodyTooLarge>() {
            return payload_too_large(None);
        }
    }
    plain_error(&match err {
        multer::Error::IncompleteStream
        | multer::Error::IncompleteHeaders
        | multer::Error::IncompleteFieldData { .. } => "Unexpected end of multipart data".into(),
        other => other.to_string(),
    })
}

/// A field value in its charset: UTF-8, or Latin-1 when the part says so.
fn decode(bytes: &[u8], charset: Option<&str>) -> String {
    match charset {
        Some("latin1" | "iso-8859-1" | "binary" | "ascii" | "us-ascii") => {
            bytes.iter().map(|&b| char::from(b)).collect()
        }
        _ => String::from_utf8_lossy(bytes).into_owned(),
    }
}
