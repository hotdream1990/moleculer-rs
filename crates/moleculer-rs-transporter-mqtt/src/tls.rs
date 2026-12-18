//! TLS client config of `mqtts://`: the roots to trust and an optional client certificate.

use std::{path::PathBuf, sync::Arc};

use moleculer_rs_core::{Error, Result};
// The ring provider lacks post-quantum groups, which is fine here.
#[allow(deprecated)]
use tokio_rustls::rustls::crypto::ring::default_provider;
use tokio_rustls::rustls::{
    ClientConfig, RootCertStore,
    pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
};

/// PEM files of the TLS options (JS `ca`, `cert` and `key`).
#[derive(Default)]
pub(crate) struct Tls {
    pub(crate) ca: Option<PathBuf>,
    pub(crate) cert: Option<PathBuf>,
    pub(crate) key: Option<PathBuf>,
}

impl Tls {
    pub(crate) fn is_set(&self) -> bool {
        self.ca.is_some() || self.cert.is_some() || self.key.is_some()
    }

    /// The client config, or `None` when no option is set: rumqttc then trusts the native roots.
    #[allow(deprecated)]
    pub(crate) fn client_config(&self) -> Result<Option<Arc<ClientConfig>>> {
        if !self.is_set() {
            return Ok(None);
        }
        let mut roots = RootCertStore::empty();
        match &self.ca {
            Some(path) => {
                for cert in CertificateDer::pem_slice_iter(&read(path)?) {
                    roots.add(cert.map_err(tls_error)?).map_err(tls_error)?;
                }
            }
            None => {
                roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
            }
        }
        let builder = ClientConfig::builder_with_provider(Arc::new(default_provider()))
            .with_safe_default_protocol_versions()
            .map_err(tls_error)?
            .with_root_certificates(roots);
        let config = match (&self.cert, &self.key) {
            (Some(cert), Some(key)) => {
                let chain = CertificateDer::pem_slice_iter(&read(cert)?)
                    .collect::<std::result::Result<Vec<_>, _>>()
                    .map_err(tls_error)?;
                let key = PrivateKeyDer::from_pem_slice(&read(key)?).map_err(tls_error)?;
                builder
                    .with_client_auth_cert(chain, key)
                    .map_err(tls_error)?
            }
            (None, None) => builder.with_no_client_auth(),
            _ => return Err(tls_error("tls_client_cert and tls_client_key go together")),
        };
        Ok(Some(Arc::new(config)))
    }
}

fn read(path: &std::path::Path) -> Result<Vec<u8>> {
    std::fs::read(path).map_err(|e| tls_error(format!("read {}: {e}", path.display())))
}

fn tls_error(err: impl std::fmt::Display) -> Error {
    Error::server(format!("MQTT TLS: {err}"))
}
