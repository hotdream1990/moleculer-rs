//! The PEM files of a `rediss://` connection: the CA to trust, and a client certificate with its key.

use std::path::{Path, PathBuf};

use moleculer_rs_core::Result;

use crate::redis_error;

#[derive(Clone, Default)]
pub(crate) struct TlsFiles {
    pub(crate) ca: Option<PathBuf>,
    pub(crate) cert: Option<PathBuf>,
    pub(crate) key: Option<PathBuf>,
}

impl TlsFiles {
    /// The files read, or `None` when no file is set.
    pub(crate) fn certs(&self) -> Result<Option<redis::TlsCertificates>> {
        let client_tls = match (&self.cert, &self.key) {
            (Some(cert), Some(key)) => Some(redis::ClientTlsConfig {
                client_cert: read(cert)?,
                client_key: read(key)?,
            }),
            (None, None) => None,
            _ => {
                return Err(redis_error(
                    "tls_client_cert and tls_client_key go together",
                ));
            }
        };
        let root_cert = self.ca.as_deref().map(read).transpose()?;
        if client_tls.is_none() && root_cert.is_none() {
            return Ok(None);
        }
        Ok(Some(redis::TlsCertificates {
            client_tls,
            root_cert,
        }))
    }
}

/// Whether `url` is a `rediss://` one: on any other scheme the TLS options would be ignored.
pub(crate) fn is_tls_url(url: &str) -> bool {
    url.get(..9)
        .is_some_and(|scheme| scheme.eq_ignore_ascii_case("rediss://"))
}

pub(crate) fn plaintext_error() -> moleculer_rs_core::Error {
    redis_error("TLS options are set but the URL is not rediss://")
}

fn read(path: &Path) -> Result<Vec<u8>> {
    std::fs::read(path).map_err(|e| redis_error(format!("read {}: {e}", path.display())))
}

/// The TLS setters of the transporter and of the discoverer.
macro_rules! tls_setters {
    () => {
        /// Trusts the PEM certificates in `path` instead of the native roots (`rediss://` only).
        #[must_use]
        pub fn tls_ca_file(mut self, path: impl Into<std::path::PathBuf>) -> Self {
            self.tls.ca = Some(path.into());
            self
        }

        /// PEM client certificate for servers that ask for one (JS `tls.cert`); needs
        /// [`tls_client_key`](Self::tls_client_key).
        #[must_use]
        pub fn tls_client_cert(mut self, path: impl Into<std::path::PathBuf>) -> Self {
            self.tls.cert = Some(path.into());
            self
        }

        /// PEM private key of the client certificate (JS `tls.key`).
        #[must_use]
        pub fn tls_client_key(mut self, path: impl Into<std::path::PathBuf>) -> Self {
            self.tls.key = Some(path.into());
            self
        }
    };
}
