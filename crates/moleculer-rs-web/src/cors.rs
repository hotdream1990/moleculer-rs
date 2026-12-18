// Ported from moleculer-web `corsHandler`, `writeCorsHeaders` and `checkOrigin`.

use hyper::{
    HeaderMap,
    header::{HeaderValue, VARY},
};
use moleculer_rs_core::{Error, Value};

use crate::{
    errors::{ERR_ORIGIN_NOT_ALLOWED, forbidden},
    response::set_header,
    settings::{Cors, Origin},
};

const DEFAULT_METHODS: [&str; 6] = ["GET", "HEAD", "PUT", "PATCH", "POST", "DELETE"];

/// Route CORS: the defaults, then the global options, then the route's own.
pub(crate) fn resolve(global: Option<&Cors>, route: Option<&Cors>) -> Option<Cors> {
    if global.is_none() && route.is_none() {
        return None;
    }
    let mut out = Cors {
        origin: Some(Origin::Single("*".into())),
        methods: Some(DEFAULT_METHODS.map(String::from).to_vec()),
        ..Cors::default()
    };
    for over in [global, route].into_iter().flatten() {
        out.origin = over.origin.clone().or(out.origin);
        out.methods = over.methods.clone().or(out.methods);
        out.allowed_headers = over.allowed_headers.clone().or(out.allowed_headers);
        out.exposed_headers = over.exposed_headers.clone().or(out.exposed_headers);
        out.credentials = over.credentials.or(out.credentials);
        out.max_age = over.max_age.or(out.max_age);
    }
    Some(out)
}

/// Sets the CORS headers when the request has an `Origin`; fails for a forbidden origin.
pub(crate) fn write(cors: &Cors, req: &HeaderMap, out: &mut HeaderMap) -> Result<(), Error> {
    let Some(origin) = req
        .get("origin")
        .and_then(|o| o.to_str().ok())
        .filter(|o| !o.is_empty())
    else {
        return Ok(());
    };
    let put = |out: &mut HeaderMap, name: &str, value: &str| {
        set_header(out, name, &Value::String(value.into()))
    };
    match &cors.origin {
        None => put(out, "Access-Control-Allow-Origin", "*"),
        Some(Origin::Single(s)) if s.is_empty() || s == "*" => {
            put(out, "Access-Control-Allow-Origin", "*")
        }
        Some(setting) if check_origin(origin, setting) => {
            put(out, "Access-Control-Allow-Origin", origin);
            vary(out, "Origin");
        }
        Some(_) => return Err(forbidden(Some(ERR_ORIGIN_NOT_ALLOWED), None)),
    }
    if cors.credentials == Some(true) {
        put(out, "Access-Control-Allow-Credentials", "true");
    }
    if let Some(list) = &cors.exposed_headers {
        put(out, "Access-Control-Expose-Headers", &list.join(", "));
    }
    // moleculer-web writes the preflight headers on every response.
    match &cors.allowed_headers {
        Some(list) => put(out, "Access-Control-Allow-Headers", &list.join(", ")),
        None => {
            if let Some(asked) = req
                .get("access-control-request-headers")
                .and_then(|h| h.to_str().ok())
            {
                vary(out, "Access-Control-Request-Headers");
                put(out, "Access-Control-Allow-Headers", asked);
            }
        }
    }
    if let Some(list) = &cors.methods {
        put(out, "Access-Control-Allow-Methods", &list.join(", "));
    }
    if let Some(age) = cors.max_age.filter(|a| *a > 0) {
        put(out, "Access-Control-Max-Age", &age.to_string());
    }
    Ok(())
}

/// Whether this is a preflight request.
pub(crate) fn is_preflight(method: &str, req: &HeaderMap) -> bool {
    method == "OPTIONS" && req.contains_key("access-control-request-method")
}

fn check_origin(origin: &str, setting: &Origin) -> bool {
    match setting {
        Origin::Fn(f) => (f.0)(origin),
        Origin::Single(s) => single(origin, s),
        Origin::List(list) => list.iter().any(|s| single(origin, s)),
    }
}

/// moleculer-web tests `setting.indexOf(origin)`, so `https://example.co` passes for
/// `https://example.com` and gets the credentials. This compares whole origins; a string may
/// still hold several, comma separated, as that test allowed.
fn single(origin: &str, setting: &str) -> bool {
    setting
        .split(',')
        .map(str::trim)
        .any(|s| s == origin || (s.contains('*') && glob(origin.as_bytes(), s.as_bytes())))
}

/// Adds `value` to `Vary` and keeps what is there: `put` would replace the header.
fn vary(out: &mut HeaderMap, value: &str) {
    let has = |out: &HeaderMap| {
        out.get_all(VARY)
            .iter()
            .filter_map(|v| v.to_str().ok())
            .flat_map(|v| v.split(','))
            .any(|t| t.trim().eq_ignore_ascii_case(value))
    };
    if !has(out)
        && let Ok(v) = HeaderValue::from_str(value)
    {
        out.append(VARY, v);
    }
}

/// `*` matches any run and `?` one byte. Never backtracks more than once per `*`: the origin
/// comes from the client.
fn glob(t: &[u8], p: &[u8]) -> bool {
    let (mut ti, mut pi) = (0, 0);
    // Where the last `*` stands in the pattern, and the text it has taken so far.
    let (mut star, mut taken) = (None, 0);
    while ti < t.len() {
        match p.get(pi) {
            Some(b'*') => {
                star = Some(pi);
                (taken, pi) = (ti, pi + 1);
            }
            Some(&c) if c == b'?' || c == t[ti] => (ti, pi) = (ti + 1, pi + 1),
            _ => match star {
                Some(at) => {
                    taken += 1;
                    (ti, pi) = (taken, at + 1);
                }
                None => return false,
            },
        }
    }
    p[pi..].iter().all(|&c| c == b'*')
}
