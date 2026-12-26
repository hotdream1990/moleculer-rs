//! Tiny HTTP/1.1 JSON POST: plain TCP, or rustls with the `http-tls` feature.

use std::time::Duration;

use tokio::{
    io::{AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::TcpStream,
    time::timeout,
};

const TIMEOUT: Duration = Duration::from_secs(30);
const MAX_RESPONSE: u64 = 64 * 1024;

/// Posts a JSON body with the Datadog API key header and returns the status code.
pub async fn post_json(url: &str, api_key: &str, body: &str) -> Result<u16, String> {
    post_json_with_headers(url, &[("DD-API-KEY", api_key)], body).await
}

/// Posts a JSON body with the given headers and returns the status code. `Content-Type` is
/// `application/json` unless a header sets it. Times out after 30 s.
pub async fn post_json_with_headers<K, V>(
    url: &str,
    headers: &[(K, V)],
    body: &str,
) -> Result<u16, String>
where
    K: AsRef<str>,
    V: AsRef<str>,
{
    timeout(TIMEOUT, send(url, headers, body))
        .await
        .map_err(|_| "request timed out".to_string())?
}

async fn send<K, V>(url: &str, headers: &[(K, V)], body: &str) -> Result<u16, String>
where
    K: AsRef<str>,
    V: AsRef<str>,
{
    let (tls, rest) = match url.split_once("://") {
        Some(("http", rest)) => (false, rest),
        Some(("https", rest)) => (true, rest),
        _ => return Err(format!("unsupported URL: {}", redact(url))),
    };
    let (authority, path) = rest.find('/').map_or((rest, "/"), |i| rest.split_at(i));
    let default_port = if tls { 443 } else { 80 };
    let (host, port) =
        host_port(authority).ok_or_else(|| format!("bad port in {}", redact(url)))?;
    let port = port.unwrap_or(default_port);
    let mut lines = String::new();
    let mut has_type = false;
    for (name, value) in headers {
        let (name, value) = (name.as_ref(), value.as_ref());
        if name.contains(['\r', '\n', ':']) || value.contains(['\r', '\n']) {
            return Err(format!("invalid header {name}"));
        }
        has_type |= name.eq_ignore_ascii_case("content-type");
        lines.push_str(&format!("{name}: {value}\r\n"));
    }
    if !has_type {
        lines.push_str("Content-Type: application/json\r\n");
    }
    let request = format!(
        "POST {path} HTTP/1.1\r\nHost: {authority}\r\n{lines}Content-Length: {}\r\n\
         Connection: close\r\n\r\n{body}",
        body.len()
    );
    let tcp = TcpStream::connect((host, port))
        .await
        .map_err(|e| e.to_string())?;
    if tls {
        exchange(connect_tls(host, tcp).await?, &request).await
    } else {
        exchange(tcp, &request).await
    }
}

/// The host and port of `host[:port]` or `[ipv6][:port]`, without the brackets.
fn host_port(authority: &str) -> Option<(&str, Option<u16>)> {
    if let Some((host, rest)) = authority.strip_prefix('[').and_then(|a| a.split_once(']')) {
        return match rest.strip_prefix(':') {
            Some(port) => Some((host, Some(port.parse().ok()?))),
            None => Some((host, None)),
        };
    }
    match authority.rsplit_once(':') {
        Some((host, port)) => Some((host, Some(port.parse().ok()?))),
        None => Some((authority, None)),
    }
}

/// The URL without its user and password, for error messages.
fn redact(url: &str) -> String {
    let start = url.find("://").map_or(0, |i| i + 3);
    match url[start..].rfind('@') {
        Some(at) => format!("{}***{}", &url[..start], &url[start + at..]),
        None => url.to_owned(),
    }
}

async fn exchange<S>(mut stream: S, request: &str) -> Result<u16, String>
where
    S: AsyncReadExt + AsyncWrite + Unpin,
{
    stream
        .write_all(request.as_bytes())
        .await
        .map_err(|e| e.to_string())?;
    stream.flush().await.map_err(|e| e.to_string())?;
    // A TLS peer may close without close_notify; what was read still counts.
    let mut response = Vec::new();
    let _ = (&mut stream)
        .take(MAX_RESPONSE)
        .read_to_end(&mut response)
        .await;
    let text = String::from_utf8_lossy(&response);
    let status = text.lines().next().and_then(|l| l.split(' ').nth(1));
    status
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| "no HTTP status in the response".to_string())
}

#[cfg(feature = "http-tls")]
// The default provider is deprecated only for lacking post-quantum key exchange.
#[allow(deprecated)]
async fn connect_tls(
    host: &str,
    tcp: TcpStream,
) -> Result<tokio_rustls::client::TlsStream<TcpStream>, String> {
    use std::sync::Arc;

    use tokio_rustls::{
        TlsConnector,
        rustls::{ClientConfig, RootCertStore, crypto::ring, pki_types::ServerName},
    };

    let mut roots = RootCertStore::empty();
    roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
    let config = ClientConfig::builder_with_provider(Arc::new(ring::default_provider()))
        .with_safe_default_protocol_versions()
        .map_err(|e| e.to_string())?
        .with_root_certificates(roots)
        .with_no_client_auth();
    let name = ServerName::try_from(host.to_owned()).map_err(|e| e.to_string())?;
    TlsConnector::from(Arc::new(config))
        .connect(name, tcp)
        .await
        .map_err(|e| e.to_string())
}

#[cfg(not(feature = "http-tls"))]
async fn connect_tls(_host: &str, _tcp: TcpStream) -> Result<TcpStream, String> {
    Err("https needs the `http-tls` feature".into())
}
