//! Opens the AMQP connection: plain, or over TLS with the `tls` feature.

use fe2o3_amqp::{Connection, connection::ConnectionHandle};
use moleculer_rs_core::Result;

use crate::link::amqp_error;

/// `amqp10://` is the Moleculer name of `amqp://`, `amqp10s://` of `amqps://`.
fn normalize(url: &str) -> String {
    for (name, scheme) in [("amqp10s://", "amqps://"), ("amqp10://", "amqp://")] {
        if let Some(rest) = url.strip_prefix(name) {
            return format!("{scheme}{rest}");
        }
    }
    url.to_owned()
}

/// PEM files of the TLS options (JS `ca`, `cert` and `key`).
#[cfg(feature = "tls")]
#[derive(Clone, Default)]
pub struct TlsFiles {
    pub ca: Option<std::path::PathBuf>,
    pub cert: Option<std::path::PathBuf>,
    pub key: Option<std::path::PathBuf>,
}

#[cfg(feature = "tls")]
impl TlsFiles {
    fn is_set(&self) -> bool {
        self.ca.is_some() || self.cert.is_some() || self.key.is_some()
    }
}

pub async fn open(
    url: &str,
    container: String,
    #[cfg(feature = "tls")] tls: &TlsFiles,
) -> Result<ConnectionHandle<()>> {
    let url = normalize(url);
    if url.starts_with("amqps://") {
        #[cfg(feature = "tls")]
        return tls::open(&url, container, tls).await;
        #[cfg(not(feature = "tls"))]
        return Err(moleculer_rs_core::Error::server(
            "AMQP 1.0: TLS URLs need the `tls` feature of moleculer-rs-transporter-amqp10",
        ));
    }
    // On amqp:// the TLS options would be ignored and the connection would be plaintext.
    #[cfg(feature = "tls")]
    if tls.is_set() {
        return Err(moleculer_rs_core::Error::server(
            "AMQP 1.0: TLS options are set but the URL is not amqps:// or amqp10s://",
        ));
    }
    Connection::builder()
        .container_id(container)
        .open(url.as_str())
        .await
        .map_err(amqp_error)
}

// The ring provider lacks post-quantum groups, which is fine here.
#[cfg(feature = "tls")]
#[allow(deprecated)]
mod tls {
    use std::{path::Path, sync::Arc};

    use fe2o3_amqp::{Connection, connection::ConnectionHandle, sasl_profile::SaslProfile};
    use moleculer_rs_core::{Error, Result};
    use tokio::net::TcpStream;
    use tokio_rustls::{
        TlsConnector,
        rustls::{
            ClientConfig, RootCertStore,
            crypto::ring::default_provider as ring_provider,
            pki_types::{CertificateDer, PrivateKeyDer, ServerName, pem::PemObject},
        },
    };
    use url::Url;

    use crate::link::amqp_error;

    const SECURE_PORT: u16 = 5671;

    fn tls_error(msg: impl std::fmt::Display) -> Error {
        Error::server(format!("AMQP 1.0 TLS: {msg}"))
    }

    /// Client config trusting the PEM file `ca`, or the native roots when `None`, and
    /// presenting the client certificate when there is one.
    fn client_config(files: &super::TlsFiles) -> Result<ClientConfig> {
        let mut roots = RootCertStore::empty();
        match &files.ca {
            Some(path) => {
                for cert in CertificateDer::pem_slice_iter(&read(path)?) {
                    roots.add(cert.map_err(tls_error)?).map_err(tls_error)?;
                }
            }
            None => {
                roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
            }
        }
        let builder = ClientConfig::builder_with_provider(Arc::new(ring_provider()))
            .with_safe_default_protocol_versions()
            .map_err(tls_error)?
            .with_root_certificates(roots);
        match (&files.cert, &files.key) {
            (Some(cert), Some(key)) => {
                let chain = CertificateDer::pem_slice_iter(&read(cert)?)
                    .collect::<std::result::Result<Vec<_>, _>>()
                    .map_err(tls_error)?;
                let key = PrivateKeyDer::from_pem_slice(&read(key)?).map_err(tls_error)?;
                builder.with_client_auth_cert(chain, key).map_err(tls_error)
            }
            (None, None) => Ok(builder.with_no_client_auth()),
            _ => Err(tls_error("tls_client_cert and tls_client_key go together")),
        }
    }

    fn read(path: &Path) -> Result<Vec<u8>> {
        std::fs::read(path).map_err(|e| tls_error(format!("read {}: {e}", path.display())))
    }

    pub async fn open(
        url: &str,
        container: String,
        files: &super::TlsFiles,
    ) -> Result<ConnectionHandle<()>> {
        let url = Url::parse(url).map_err(tls_error)?;
        let host = url.host_str().ok_or_else(|| tls_error("URL has no host"))?;
        let connector = TlsConnector::from(Arc::new(client_config(files)?));
        let tcp = TcpStream::connect((host, url.port().unwrap_or(SECURE_PORT)))
            .await
            .map_err(tls_error)?;
        let name = ServerName::try_from(host.to_owned()).map_err(tls_error)?;
        let stream = connector.connect(name, tcp).await.map_err(tls_error)?;
        // The TLS handshake is done, so AMQP starts as on a plain stream.
        let mut builder = Connection::builder()
            .container_id(container)
            .scheme("amqp")
            .hostname(host);
        if let Ok(profile) = SaslProfile::try_from(&url) {
            builder = builder.sasl_profile(profile);
        }
        builder.open_with_stream(stream).await.map_err(amqp_error)
    }
}
