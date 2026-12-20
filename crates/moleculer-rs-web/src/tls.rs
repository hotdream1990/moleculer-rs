// HTTPS: the server certificate and key (moleculer-web's `https` setting) and ALPN.

use std::{path::PathBuf, sync::Arc};

use moleculer_rs_core::{Error, Result};
#[allow(deprecated)] // see `acceptor`
use tokio_rustls::{
    TlsAcceptor,
    rustls::{
        RootCertStore, ServerConfig,
        crypto::ring::default_provider as ring_provider,
        pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
        server::WebPkiClientVerifier,
    },
};

/// Certificate chain and private key, as PEM files; they turn HTTPS on.
///
/// Build it with [`Https::new`] and the setters; the type is `#[non_exhaustive]`.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Https {
    /// PEM file with the certificate and the chain.
    pub cert: PathBuf,
    /// PEM file with the private key.
    pub key: PathBuf,
    /// PEM file with the CAs that sign client certificates (Node's `ca` with `requestCert`).
    /// When set, a client must present a certificate from one of them.
    pub client_ca: Option<PathBuf>,
    /// With `client_ca`: let clients without a certificate in (`rejectUnauthorized: false`);
    /// a certificate that is sent must still be valid.
    pub client_cert_optional: bool,
}

impl Https {
    /// HTTPS with the given certificate and key files.
    pub fn new(cert: impl Into<PathBuf>, key: impl Into<PathBuf>) -> Self {
        Self {
            cert: cert.into(),
            key: key.into(),
            client_ca: None,
            client_cert_optional: false,
        }
    }

    /// Asks clients for a certificate signed by one of the CAs in this PEM file.
    pub fn client_ca(mut self, ca: impl Into<PathBuf>) -> Self {
        self.client_ca = Some(ca.into());
        self
    }

    /// With a client CA: accepts clients that send no certificate.
    pub fn client_cert_optional(mut self, optional: bool) -> Self {
        self.client_cert_optional = optional;
        self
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
        let provider = Arc::new(ring_provider());
        let builder = ServerConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .map_err(|e| fail(e.to_string()))?;
        let builder = match &self.client_ca {
            None => builder.with_no_client_auth(),
            Some(path) => {
                let mut roots = RootCertStore::empty();
                for ca in CertificateDer::pem_slice_iter(&read(path)?) {
                    let ca = ca.map_err(|e| fail(e.to_string()))?;
                    roots.add(ca).map_err(|e| fail(e.to_string()))?;
                }
                let mut verifier =
                    WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider);
                if self.client_cert_optional {
                    verifier = verifier.allow_unauthenticated();
                }
                let verifier = verifier.build().map_err(|e| fail(e.to_string()))?;
                builder.with_client_cert_verifier(verifier)
            }
        };
        let mut config = builder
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
