//! TLS client config for the brokers (rustls with the `ring` provider).

use std::{
    path::{Path, PathBuf},
    sync::Arc,
};

use moleculer_rs_core::{Error, Result};
#[allow(deprecated)] // the ring provider lacks post-quantum groups, which is fine here
use rustls::{
    ClientConfig, RootCertStore,
    crypto::ring::default_provider as ring_provider,
    pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
};

/// PEM files of the TLS options (JS `tls.ca`, `tls.cert` and `tls.key`).
#[derive(Default)]
pub(crate) struct Files {
    pub(crate) ca: Option<PathBuf>,
    pub(crate) cert: Option<PathBuf>,
    pub(crate) key: Option<PathBuf>,
}

/// Builds a client config trusting the PEM file `ca`, or the native roots when `None`, and
/// presenting the client certificate when there is one.
#[allow(deprecated)] // the ring provider lacks post-quantum groups, which is fine here
pub(crate) fn client_config(files: &Files) -> Result<Arc<ClientConfig>> {
    let mut roots = RootCertStore::empty();
    match &files.ca {
        Some(path) => {
            for cert in CertificateDer::pem_slice_iter(&read(path)?) {
                roots
                    .add(cert.map_err(|e| tls_error(e.to_string()))?)
                    .map_err(|e| tls_error(e.to_string()))?;
            }
        }
        None => {
            roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
        }
    }
    let builder = ClientConfig::builder_with_provider(Arc::new(ring_provider()))
        .with_safe_default_protocol_versions()
        .map_err(|e| tls_error(e.to_string()))?
        .with_root_certificates(roots);
    let config = match (&files.cert, &files.key) {
        (Some(cert), Some(key)) => {
            let chain = CertificateDer::pem_slice_iter(&read(cert)?)
                .collect::<std::result::Result<Vec<_>, _>>()
                .map_err(|e| tls_error(e.to_string()))?;
            let key =
                PrivateKeyDer::from_pem_slice(&read(key)?).map_err(|e| tls_error(e.to_string()))?;
            builder
                .with_client_auth_cert(chain, key)
                .map_err(|e| tls_error(e.to_string()))?
        }
        (None, None) => builder.with_no_client_auth(),
        _ => {
            return Err(tls_error(
                "tls_client_cert and tls_client_key go together".into(),
            ));
        }
    };
    Ok(Arc::new(config))
}

fn read(path: &Path) -> Result<Vec<u8>> {
    std::fs::read(path).map_err(|e| tls_error(format!("read {}: {e}", path.display())))
}

fn tls_error(msg: String) -> Error {
    Error::server(format!("Kafka TLS: {msg}"))
}
