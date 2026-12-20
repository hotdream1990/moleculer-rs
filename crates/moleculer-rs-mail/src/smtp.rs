use std::time::Duration;

use lettre::{
    AsyncSmtpTransport, AsyncTransport, Message, Tokio1Executor,
    message::{Mailbox, MultiPart, SinglePart, header::ContentType},
    transport::smtp::{
        authentication::Credentials,
        client::{Certificate, Tls, TlsParameters},
    },
};
use moleculer_rs_core::{Error, Result};

use crate::mail::Mail;

/// How the connection to the server is protected.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Security {
    /// Plain connection, upgraded with STARTTLS, which is required (usually port 587).
    #[default]
    StartTls,
    /// TLS from the first byte (usually port 465).
    Tls,
    /// No encryption: only for a server on the same machine or network.
    None,
}

/// Where and how to send. Build it with [`new`](Self::new) and the setters.
#[derive(Debug, Clone)]
pub struct SmtpOptions {
    host: String,
    port: u16,
    security: Security,
    credentials: Option<(String, String)>,
    from: String,
    from_name: Option<String>,
    reply_to: Option<String>,
    timeout: Duration,
    connect_to: Option<String>,
    root_certificates: Vec<Vec<u8>>,
    skip_cert_verification: bool,
}

impl SmtpOptions {
    /// Sends from `from` through the server `host`: port 587 with STARTTLS, 30 s timeout.
    pub fn new(host: impl Into<String>, from: impl Into<String>) -> Self {
        Self {
            host: host.into(),
            port: 587,
            security: Security::StartTls,
            credentials: None,
            from: from.into(),
            from_name: None,
            reply_to: None,
            timeout: Duration::from_secs(30),
            connect_to: None,
            root_certificates: Vec::new(),
            skip_cert_verification: false,
        }
    }

    /// The port of the server.
    #[must_use]
    pub fn port(mut self, port: u16) -> Self {
        self.port = port;
        self
    }

    /// How the connection is protected.
    #[must_use]
    pub fn security(mut self, security: Security) -> Self {
        self.security = security;
        self
    }

    /// User and password of the server.
    #[must_use]
    pub fn credentials(mut self, user: impl Into<String>, password: impl Into<String>) -> Self {
        self.credentials = Some((user.into(), password.into()));
        self
    }

    /// Name shown for the sender.
    #[must_use]
    pub fn from_name(mut self, name: impl Into<String>) -> Self {
        self.from_name = Some(name.into());
        self
    }

    /// Address replies go to, for messages that do not have their own.
    #[must_use]
    pub fn reply_to(mut self, address: impl Into<String>) -> Self {
        self.reply_to = Some(address.into());
        self
    }

    /// The longest a [`send`](Smtp::send) may take, connecting included, and the longest the
    /// server may take to answer each command. Default 30 s.
    #[must_use]
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Connects to this address instead of resolving `host`, which still names the server in the
    /// TLS handshake. For a server that a user typed in, resolve it yourself, refuse private
    /// addresses, and pass the address that passed.
    #[must_use]
    pub fn connect_to(mut self, address: impl Into<String>) -> Self {
        self.connect_to = Some(address.into());
        self
    }

    /// Trusts the certificates in `pem` (one, or a bundle) next to the public roots, for a server
    /// whose certificate comes from a private CA or is self-signed. Without it only the public
    /// roots built into the crate are trusted: the system store and `SSL_CERT_FILE` are not read.
    /// Can be called more than once. The certificate and the name of the server are still
    /// checked; nothing here turns the check off. [`Smtp::new`] fails with `MAIL_INVALID` when
    /// `pem` holds no valid certificate. Has no effect with [`Security::None`].
    #[must_use]
    pub fn root_certificate(mut self, pem: impl AsRef<[u8]>) -> Self {
        self.root_certificates.push(pem.as_ref().to_vec());
        self
    }

    /// Accepts any certificate of the server, whoever signed it and for whatever name, when
    /// `skip` is `true`. Default `false`. **Whoever sits on the path to the server can then read
    /// the SMTP password and the mails**: use it only for a trusted internal relay or for a test
    /// environment, and prefer [`root_certificate`](Self::root_certificate), which keeps the
    /// check. Together with `root_certificate` this wins, and the roots given are not used (they
    /// still have to be valid PEM). Building the sender logs a warning when it is on. Has no
    /// effect with [`Security::None`].
    #[must_use]
    pub fn danger_skip_cert_verification(mut self, skip: bool) -> Self {
        self.skip_cert_verification = skip;
        self
    }
}

/// A sender: the connection settings plus who the messages come from.
#[derive(Clone)]
pub struct Smtp {
    transport: AsyncSmtpTransport<Tokio1Executor>,
    timeout: Duration,
    from: Mailbox,
    reply_to: Option<Mailbox>,
}

impl Smtp {
    /// Prepares the sender; nothing connects until the first [`send`](Self::send). Fails with a
    /// client error when an address or the TLS name of the server is not valid.
    pub fn new(options: SmtpOptions) -> Result<Self> {
        let host = options.host.trim();
        let server = options.connect_to.as_deref().unwrap_or(host).to_owned();
        let roots = options
            .root_certificates
            .iter()
            .enumerate()
            .map(|(n, pem)| {
                Certificate::from_pem(pem).map_err(|e| {
                    invalid(format!(
                        "The root certificate no. {} is not a valid PEM certificate: {e}",
                        n + 1
                    ))
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let skip = options.skip_cert_verification && options.security != Security::None;
        if skip {
            tracing::warn!(
                "Certificate verification of the mail server '{host}' is off: its password and mails can be read by whoever is on the path"
            );
        }
        let tls = |what: &str| {
            roots
                .iter()
                .fold(TlsParameters::builder(host.to_owned()), |builder, root| {
                    builder.add_root_certificate(root.clone())
                })
                .dangerous_accept_invalid_certs(skip)
                .dangerous_accept_invalid_hostnames(skip)
                .build()
                .map_err(|e| invalid(format!("Cannot start {what} for '{host}': {e}")))
        };
        let builder = AsyncSmtpTransport::<Tokio1Executor>::builder_dangerous(server)
            .port(options.port)
            .timeout(Some(options.timeout));
        let mut builder = match options.security {
            Security::StartTls => builder.tls(Tls::Required(tls("STARTTLS")?)),
            Security::Tls => builder.tls(Tls::Wrapper(tls("TLS")?)),
            Security::None => builder.tls(Tls::None),
        };
        if let Some((user, password)) = options.credentials.filter(|(user, _)| !user.is_empty()) {
            builder = builder.credentials(Credentials::new(user, password));
        }
        Ok(Self {
            transport: builder.build(),
            timeout: options.timeout,
            from: mailbox(options.from_name.as_deref(), &options.from)?,
            reply_to: options
                .reply_to
                .as_deref()
                .map(|address| mailbox(None, address))
                .transpose()?,
        })
    }

    /// Sends a message. Errors: kind `MAIL_INVALID` (400, not retryable) for an address or body
    /// that cannot be made into a message, `MAIL_REJECTED` (502, not retryable) when the server
    /// refuses it for good, `MAIL_TLS` (502, not retryable) when the connection cannot be
    /// secured (the [`Security`] does not match the port, the server has no STARTTLS, the
    /// certificate is not accepted), `MAIL_UNAVAILABLE` (503, retryable) when the server cannot
    /// be reached, times out or asks to try later.
    pub async fn send(&self, mail: &Mail) -> Result<()> {
        let message = self.message(mail)?;
        // lettre's own timeout does not cover a server that accepts and never greets.
        let sent = tokio::time::timeout(self.timeout, self.transport.send(message))
            .await
            .map_err(|_| {
                unavailable(format!(
                    "The mail server did not answer in {:?}",
                    self.timeout
                ))
            })?;
        sent.map(drop).map_err(|err| {
            if is_tls(&err) {
                Error::new(
                    format!("Cannot secure the connection to the mail server: {err}"),
                    502,
                    "MAIL_TLS",
                )
            } else if err.is_permanent() {
                Error::new(
                    format!("The mail server refuses the message: {err}"),
                    502,
                    "MAIL_REJECTED",
                )
            } else {
                unavailable(format!("The mail server is not available: {err}"))
            }
        })
    }

    fn message(&self, mail: &Mail) -> Result<Message> {
        let mut builder = Message::builder()
            .from(self.from.clone())
            .to(mailbox(mail.to_name.as_deref(), &mail.to)?)
            .subject(mail.subject.replace(['\r', '\n'], " "));
        let reply_to = match mail.reply_to.as_deref() {
            Some(address) => Some(mailbox(None, address)?),
            None => self.reply_to.clone(),
        };
        if let Some(reply_to) = reply_to {
            builder = builder.reply_to(reply_to);
        }
        let built = match (mail.html.is_empty(), mail.text.is_empty()) {
            (false, false) => builder.multipart(MultiPart::alternative_plain_html(
                mail.text.clone(),
                mail.html.clone(),
            )),
            (false, true) => builder.singlepart(
                SinglePart::builder()
                    .header(ContentType::TEXT_HTML)
                    .body(mail.html.clone()),
            ),
            (true, _) => builder.singlepart(
                SinglePart::builder()
                    .header(ContentType::TEXT_PLAIN)
                    .body(mail.text.clone()),
            ),
        };
        built.map_err(|err| invalid(format!("Cannot build the message: {err}")))
    }
}

/// Whether the connection failed on TLS: lettre says so for a failed upgrade, but a handshake
/// that fails right after connecting (a port that does not speak TLS, a certificate that is not
/// accepted) is only a connection error whose cause is a rustls error, and a server without
/// STARTTLS is a client error.
fn is_tls(err: &lettre::transport::smtp::Error) -> bool {
    if err.is_tls() || (err.is_client() && err.to_string().contains("STARTTLS")) {
        return true;
    }
    let mut cause: Option<&(dyn std::error::Error + 'static)> = Some(err);
    while let Some(current) = cause {
        let wrapped = current
            .downcast_ref::<std::io::Error>()
            .and_then(std::io::Error::get_ref);
        if current.is::<rustls::Error>() || wrapped.is_some_and(|inner| inner.is::<rustls::Error>())
        {
            return true;
        }
        cause = current.source();
    }
    false
}

fn mailbox(name: Option<&str>, address: &str) -> Result<Mailbox> {
    let parsed = address
        .trim()
        .parse()
        .map_err(|err| invalid(format!("'{address}' is not a valid address: {err}")))?;
    let name = name
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .map(|name| name.replace(['\r', '\n'], " "));
    Ok(Mailbox::new(name, parsed))
}

fn unavailable(message: String) -> Error {
    Error::retryable_error(message, 503, "MAIL_UNAVAILABLE")
}

fn invalid(message: String) -> Error {
    Error::new(message, 400, "MAIL_INVALID")
}
