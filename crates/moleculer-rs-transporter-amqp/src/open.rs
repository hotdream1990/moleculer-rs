//! Opens the connection: plain, or over TLS with the `tls` feature.

use lapin::{Connection, ConnectionProperties};
use moleculer_rs_core::Result;

use crate::{Target, amqp_error};

/// PEM files of the TLS options (JS `ca`, `cert` and `key`).
#[cfg(feature = "tls")]
#[derive(Clone, Default)]
pub(crate) struct TlsFiles {
    pub(crate) ca: Option<std::path::PathBuf>,
    pub(crate) cert: Option<std::path::PathBuf>,
    pub(crate) key: Option<std::path::PathBuf>,
}

pub(crate) async fn open(target: &Target) -> Result<Connection> {
    let url = target.next_url();
    let props = ConnectionProperties::default();
    #[cfg(feature = "tls")]
    if let Some(config) = tls_config(&target.tls)? {
        // On amqp:// lapin would ignore the options and connect in plaintext.
        if !url
            .get(..8)
            .is_some_and(|s| s.eq_ignore_ascii_case("amqps://"))
        {
            return Err(amqp_error(
                "TLS options are set but the URL is not amqps://",
            ));
        }
        let runtime = lapin::runtime::default_runtime().map_err(amqp_error)?;
        return Connection::connect_with_config(url, props, config, runtime)
            .await
            .map_err(amqp_error);
    }
    Connection::connect(url, props).await.map_err(amqp_error)
}

/// The extra trusted roots and the client identity; `None` when no option is set.
#[cfg(feature = "tls")]
fn tls_config(files: &TlsFiles) -> Result<Option<lapin::tcp::OwnedTLSConfig>> {
    let read = |path: &std::path::Path| {
        std::fs::read(path).map_err(|e| {
            moleculer_rs_core::Error::server(format!("AMQP: read {}: {e}", path.display()))
        })
    };
    let identity = match (&files.cert, &files.key) {
        (Some(cert), Some(key)) => Some(lapin::tcp::OwnedIdentity::PKCS8 {
            pem: read(cert)?,
            key: read(key)?,
        }),
        (None, None) => None,
        _ => {
            return Err(moleculer_rs_core::Error::server(
                "AMQP: tls_client_cert and tls_client_key go together",
            ));
        }
    };
    let cert_chain = match &files.ca {
        Some(path) => Some(String::from_utf8(read(path)?).map_err(|e| {
            moleculer_rs_core::Error::server(format!("AMQP: {}: {e}", path.display()))
        })?),
        None => None,
    };
    if identity.is_none() && cert_chain.is_none() {
        return Ok(None);
    }
    Ok(Some(lapin::tcp::OwnedTLSConfig {
        identity,
        cert_chain,
    }))
}
