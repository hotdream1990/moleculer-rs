// Tiny HTTP/1.1 POST for the Datadog reporter: plain TCP, or rustls with `datadog-tls`.

use std::time::Duration;

use tokio::{
    io::{AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::TcpStream,
    time::timeout,
};

const TIMEOUT: Duration = Duration::from_secs(30);
const MAX_RESPONSE: u64 = 64 * 1024;

/// Posts a JSON body and returns the status code.
pub(crate) async fn post_json(url: &str, api_key: &str, body: &str) -> Result<u16, String> {
    timeout(TIMEOUT, send(url, api_key, body))
        .await
        .map_err(|_| "request timed out".to_string())?
}

async fn send(url: &str, api_key: &str, body: &str) -> Result<u16, String> {
    let (tls, rest) = match url.split_once("://") {
        Some(("http", rest)) => (false, rest),
        Some(("https", rest)) => (true, rest),
        _ => return Err(format!("unsupported URL: {url}")),
    };
    let (authority, path) = rest.find('/').map_or((rest, "/"), |i| rest.split_at(i));
    let default_port = if tls { 443 } else { 80 };
    let (host, port) = match authority.rsplit_once(':') {
        Some((h, p)) => (h, p.parse().map_err(|_| format!("bad port in {url}"))?),
        None => (authority, default_port),
    };
    let request = format!(
        "POST {path} HTTP/1.1\r\nHost: {authority}\r\nDD-API-KEY: {api_key}\r\n\
         Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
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

#[cfg(feature = "datadog-tls")]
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

#[cfg(not(feature = "datadog-tls"))]
async fn connect_tls(_host: &str, _tcp: TcpStream) -> Result<TcpStream, String> {
    Err("https needs the `datadog-tls` feature".into())
}
