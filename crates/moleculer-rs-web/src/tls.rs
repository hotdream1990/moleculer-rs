// HTTPS: the server certificate and key (moleculer-web's `https` setting) and ALPN.

use std::{path::PathBuf, sync::Arc};

use moleculer_rs_core::{Error, Result};
#[allow(deprecated)] // see `acceptor`
use tokio_rustls::{
    TlsAcceptor,
    rustls::{
        ServerConfig,
        crypto::ring::default_provider as ring_provider,
        pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
    },
};

/// Certificate chain and private key, as PEM files; they turn HTTPS on.
#[derive(Debug, Clone)]
pub struct Https {
    /// PEM file with the certificate and the chain.
    pub cert: PathBuf,
    /// PEM file with the private key.
    pub key: PathBuf,
}

impl Https {
    /// HTTPS with the given certificate and key files.
    pub fn new(cert: impl Into<PathBuf>, key: impl Into<PathBuf>) -> Self {
        Self {
            cert: cert.into(),
            key: key.into(),
        }
    }

    /// Reads the files. With `http2`, ALPN offers only `h2`, like Node's `http2.createSecureServer`.
    #[allow(deprecated)] // the ring provider lacks post-quantum groups, which is fine here
    pub(crate) fn acceptor(&self, http2: bool) -> Result<TlsAcceptor> {
        let read = |path: &PathBuf| {
            std::fs::read(path).map_err(|e| fail(format!("read {}: {e}", path.display())))
        };
        let (cert, key) = (read(&self.cert)?, read(&self.key)?);
        let chain = CertificateDer::pem_slice_iter(&cert)
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|e| fail(e.to_string()))?;
        let key = PrivateKeyDer::from_pem_slice(&key).map_err(|e| fail(e.to_string()))?;
        let mut config = ServerConfig::builder_with_provider(Arc::new(ring_provider()))
            .with_safe_default_protocol_versions()
            .map_err(|e| fail(e.to_string()))?
            .with_no_client_auth()
            .with_single_cert(chain, key)
            .map_err(|e| fail(e.to_string()))?;
        config.alpn_protocols = vec![if http2 {
            b"h2".to_vec()
        } else {
            b"http/1.1".to_vec()
        }];
        Ok(TlsAcceptor::from(Arc::new(config)))
    }
}

fn fail(msg: String) -> Error {
    Error::server(format!("Server TLS: {msg}"))
}
