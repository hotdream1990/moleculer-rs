//! TLS client config for the brokers (rustls with the `ring` provider).

use std::{path::Path, sync::Arc};

use moleculer_rs_core::{Error, Result};
#[allow(deprecated)] // the ring provider lacks post-quantum groups, which is fine here
use rustls::{
    ClientConfig, RootCertStore,
    crypto::ring::default_provider as ring_provider,
    pki_types::{CertificateDer, pem::PemObject},
};

/// Builds a client config trusting the PEM file `ca_file`, or the native roots when `None`.
#[allow(deprecated)] // the ring provider lacks post-quantum groups, which is fine here
pub fn client_config(ca_file: Option<&Path>) -> Result<Arc<ClientConfig>> {
    let mut roots = RootCertStore::empty();
    match ca_file {
        Some(path) => {
            let pem = std::fs::read(path)
                .map_err(|e| tls_error(format!("read {}: {e}", path.display())))?;
            for cert in CertificateDer::pem_slice_iter(&pem) {
                roots
                    .add(cert.map_err(|e| tls_error(e.to_string()))?)
                    .map_err(|e| tls_error(e.to_string()))?;
            }
        }
        None => {
            roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
        }
    }
    let config = ClientConfig::builder_with_provider(Arc::new(ring_provider()))
        .with_safe_default_protocol_versions()
        .map_err(|e| tls_error(e.to_string()))?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(Arc::new(config))
}

fn tls_error(msg: String) -> Error {
    Error::server(format!("Kafka TLS: {msg}"))
}
