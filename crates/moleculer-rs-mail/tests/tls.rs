//! TLS of `Smtp`: private CAs given with `root_certificate`. The tests that need a server with a
//! certificate are ignored until `TEST_SMTP_TLS_DIR` is set; see `tests/README.md`.
use std::{
    future::Future,
    path::PathBuf,
    pin::Pin,
    sync::{Arc, Mutex},
};

use moleculer_rs_mail::{Mail, Security, Smtp, SmtpOptions};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader},
    net::TcpListener,
};
use tokio_rustls::TlsAcceptor;

/// A CA certificate, only its public part: to see that a PEM is taken or refused.
const CA_PEM: &str = "-----BEGIN CERTIFICATE-----\nMIIC+jCCAeKgAwIBAgIUavdkNF37qsutSol9Z+aFuqByidswDQYJKoZIhvcNAQEL\nBQAwFTETMBEGA1UEAwwKaW50ZXJvcC1jYTAeFw0yNjEyMTcwNzQzMTRaFw0yNzAx\nMTYwNzQzMTRaMBUxEzARBgNVBAMMCmludGVyb3AtY2EwggEiMA0GCSqGSIb3DQEB\nAQUAA4IBDwAwggEKAoIBAQCzptQTvYPU4HsZ7jAIC+DRPVeZJnRWRwLSoJ7GJsP4\nP71rZJzLdfjLkGPM29qbhKNr7u+tRMiJurjQBRFgYr+XDVpvmwLHWelapoaZ3JIp\n8uqv19erf5PFLmmK/gwikz0YFjHbvDmDg6irS3g8ZbCsMBB25YRy9lWzOEqaWJ5i\niMN+Vu4N69idys+q1diOawMNMfjfpQjqANG46l38MHpMHRORdGvTXbLXI0TXWajv\n7yNeOnWbTblY+ObCMW1cEqaEPFR+y6CfmE7ZoBiE2md7Obz/NaV8YEPjXzy1ux9q\nCADhPWs5jWzv5txqM35tlpC5RQaFJwL5qwxDE6yQXYBxAgMBAAGjQjBAMB0GA1Ud\nDgQWBBQsV2A7IKOzh7yqgavSmk1nbqJg1DAPBgNVHRMBAf8EBTADAQH/MA4GA1Ud\nDwEB/wQEAwIBBjANBgkqhkiG9w0BAQsFAAOCAQEAl8BcFEm89nfQKyPbkNXofVYz\ndRUv+PMg7O2gDwY45f4GoZpLTEZfQAioO0jCL8guQZ4pBQTD17hUqHt/rwJPUViA\nn21qLRKYFO+L1YSUzgGedHw82MBWNcthrTmJbQ9FRgOUfYEcwGU1Z9KIcgb125+0\nW5zwltbflgkPyP3waFuoyenO3Me2FTtGGtTGLYhb23hvGxO9uaLM2rsWfUNGihi8\ne2cv0nocoCa0ddEmpbAyUFQ50PruMVtRMmJu9BpJixr5dVnme0cJz8brMqq7I18s\nQBg7aXHklayoKms4BaQFK0E6txegDLvZByAZZ/XNKXtC/tHMn8xSIUNbRdBbVQ==\n-----END CERTIFICATE-----";

type Inbox = Arc<Mutex<Vec<String>>>;

trait Io: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Io for T {}

/// `(kind, code, message)` of the error that building the sender gave.
fn failure(result: moleculer_rs_core::Result<Smtp>) -> (String, u16, String) {
    let e = result.err().expect("an error");
    (e.kind.clone(), e.code, e.message.clone())
}

#[test]
fn a_root_certificate_that_is_not_a_certificate_fails_when_the_sender_is_built() {
    let base = || SmtpOptions::new("mail.example.com", "noreply@example.com");
    for (what, pem) in [
        ("not PEM", "hello"),
        ("empty", ""),
        (
            "a key and no certificate",
            "-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n",
        ),
        (
            "a certificate that is not one",
            "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n",
        ),
    ] {
        let (kind, code, message) = failure(Smtp::new(base().root_certificate(pem)));
        assert_eq!(
            (kind.as_str(), code),
            ("MAIL_INVALID", 400),
            "{what}: {message}"
        );
        assert!(
            !message.contains("AAAA"),
            "{what}: the PEM is not repeated: {message}"
        );
    }
    // The one that is wrong is named: the good one before it is not blamed.
    let options = base().root_certificate(CA_PEM).root_certificate("x");
    let (kind, _, message) = failure(Smtp::new(options));
    assert_eq!(kind, "MAIL_INVALID");
    assert!(message.contains("no. 2"), "{message}");
    // Every kind of connection that has TLS checks it.
    for security in [Security::StartTls, Security::Tls] {
        assert!(Smtp::new(base().security(security).root_certificate("x")).is_err());
    }
}

#[test]
fn skipping_the_verification_builds_and_still_wants_valid_roots() {
    let base = || SmtpOptions::new("mail.example.com", "noreply@example.com");
    for security in [Security::StartTls, Security::Tls, Security::None] {
        Smtp::new(
            base()
                .security(security)
                .danger_skip_cert_verification(true),
        )
        .unwrap();
        Smtp::new(
            base()
                .security(security)
                .danger_skip_cert_verification(false),
        )
        .unwrap();
    }
    let both = base()
        .root_certificate(CA_PEM)
        .danger_skip_cert_verification(true);
    Smtp::new(both).unwrap();
    let (kind, _, message) = failure(Smtp::new(
        base()
            .root_certificate("x")
            .danger_skip_cert_verification(true),
    ));
    assert_eq!(kind, "MAIL_INVALID", "{message}");
}

#[test]
fn a_certificate_or_a_bundle_of_them_is_accepted_as_bytes_or_text() {
    let base = || SmtpOptions::new("mail.example.com", "noreply@example.com");
    Smtp::new(base().root_certificate(CA_PEM)).unwrap();
    Smtp::new(
        base()
            .root_certificate(CA_PEM.as_bytes())
            .security(Security::Tls),
    )
    .unwrap();
    let bundle = format!("{CA_PEM}\n{CA_PEM}");
    Smtp::new(base().root_certificate(&bundle).root_certificate(CA_PEM)).unwrap();
}

fn tls_dir() -> PathBuf {
    std::env::var_os("TEST_SMTP_TLS_DIR")
        .map(PathBuf::from)
        .expect("TEST_SMTP_TLS_DIR: a directory with ca.crt, server.crt and server.key")
}

fn read_ca() -> String {
    std::fs::read_to_string(tls_dir().join("ca.crt")).unwrap()
}

// The default provider is deprecated only for lacking post-quantum key exchange.
#[allow(deprecated)]
fn acceptor() -> TlsAcceptor {
    let dir = tls_dir();
    let certs = CertificateDer::pem_file_iter(dir.join("server.crt"))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let key = PrivateKeyDer::from_pem_file(dir.join("server.key")).unwrap();
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .unwrap();
    TlsAcceptor::from(Arc::new(config))
}

/// Speaks just enough SMTP. With `starttls` it offers STARTTLS and upgrades the connection, as a
/// server on port 587 does; without it the connection is TLS already when the client says hello.
fn session(
    stream: Box<dyn Io>,
    starttls: Option<TlsAcceptor>,
    greet: bool,
    inbox: Inbox,
) -> Pin<Box<dyn Future<Output = ()> + Send>> {
    Box::pin(async move {
        let mut io = BufReader::new(stream);
        if greet {
            let _ = io.get_mut().write_all(b"220 test ESMTP\r\n").await;
        }
        let mut line = String::new();
        loop {
            line.clear();
            if io.read_line(&mut line).await.unwrap_or(0) == 0 {
                return;
            }
            let upper = line.to_ascii_uppercase();
            let reply: &str = if upper.starts_with("EHLO") {
                if starttls.is_some() {
                    "250-test\r\n250 STARTTLS\r\n"
                } else {
                    "250 test\r\n"
                }
            } else if upper.starts_with("STARTTLS") {
                let Some(acceptor) = starttls else { return };
                let _ = io.get_mut().write_all(b"220 go ahead\r\n").await;
                let Ok(tls) = acceptor.accept(io.into_inner()).await else {
                    return;
                };
                return session(Box::new(tls), None, false, inbox).await;
            } else if upper.starts_with("DATA") {
                let _ = io.get_mut().write_all(b"354 go on\r\n").await;
                let mut data = String::new();
                loop {
                    line.clear();
                    if io.read_line(&mut line).await.unwrap_or(0) == 0 || line == ".\r\n" {
                        break;
                    }
                    data.push_str(&line);
                }
                inbox.lock().unwrap().push(data);
                "250 queued\r\n"
            } else if upper.starts_with("QUIT") {
                let _ = io.get_mut().write_all(b"221 bye\r\n").await;
                return;
            } else {
                "250 ok\r\n"
            };
            let _ = io.get_mut().write_all(reply.as_bytes()).await;
        }
    })
}

/// A server with the certificate of the test directory; `implicit` is TLS from the first byte.
async fn tls_server(implicit: bool) -> (u16, Inbox) {
    let acceptor = acceptor();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let inbox = Inbox::default();
    let sink = inbox.clone();
    tokio::spawn(async move {
        while let Ok((tcp, _)) = listener.accept().await {
            let (acceptor, sink) = (acceptor.clone(), sink.clone());
            tokio::spawn(async move {
                if implicit {
                    if let Ok(tls) = acceptor.accept(tcp).await {
                        session(Box::new(tls), None, true, sink).await;
                    }
                } else {
                    session(Box::new(tcp), Some(acceptor), true, sink).await;
                }
            });
        }
    });
    (port, inbox)
}

/// The test certificate is for `localhost`; the connection goes to the listener by address.
fn options(port: u16, security: Security) -> SmtpOptions {
    SmtpOptions::new("localhost", "noreply@example.com")
        .port(port)
        .security(security)
        .connect_to("127.0.0.1")
}

fn mail() -> Mail {
    Mail::new("ann@example.org", "Hello", "<p>Hi</p>", "Hi")
}

/// The send fails with `MAIL_TLS` and the cause is `cause`, not some other failure of the handshake.
async fn refused(smtp: &Smtp, cause: &str) {
    let e = smtp.send(&mail()).await.unwrap_err();
    assert_eq!(
        (e.kind.as_str(), e.code, e.retryable),
        ("MAIL_TLS", 502, false),
        "{e:?}"
    );
    assert!(e.message.contains(cause), "{}", e.message);
}

#[tokio::test]
#[ignore = "needs a CA and a server certificate, see tests/README.md"]
async fn a_server_of_a_private_ca_is_trusted_with_the_ca_and_refused_without_it() {
    for (security, implicit) in [(Security::Tls, true), (Security::StartTls, false)] {
        let (port, inbox) = tls_server(implicit).await;
        refused(
            &Smtp::new(options(port, security)).unwrap(),
            "UnknownIssuer",
        )
        .await;
        assert!(
            inbox.lock().unwrap().is_empty(),
            "nothing goes over an unverified connection"
        );

        let trusting = Smtp::new(options(port, security).root_certificate(read_ca())).unwrap();
        trusting.send(&mail()).await.unwrap();
        assert_eq!(inbox.lock().unwrap().len(), 1, "{security:?}");

        // A bundle with other certificates in it, and a second call, trust the same way.
        let bundle = format!("{CA_PEM}\n{}", read_ca());
        let both = options(port, security)
            .root_certificate(CA_PEM)
            .root_certificate(bundle);
        Smtp::new(both).unwrap().send(&mail()).await.unwrap();
        assert_eq!(inbox.lock().unwrap().len(), 2, "{security:?}");
    }
}

#[tokio::test]
#[ignore = "needs a CA and a server certificate, see tests/README.md"]
async fn skipping_the_verification_accepts_an_unknown_issuer_and_another_name() {
    for (security, implicit) in [(Security::Tls, true), (Security::StartTls, false)] {
        let (port, inbox) = tls_server(implicit).await;
        // Off by default, and `false` is the default.
        refused(
            &Smtp::new(options(port, security)).unwrap(),
            "UnknownIssuer",
        )
        .await;
        let off = options(port, security).danger_skip_cert_verification(false);
        refused(&Smtp::new(off).unwrap(), "UnknownIssuer").await;
        assert!(inbox.lock().unwrap().is_empty());

        // The issuer is not trusted and the name does not match: the handshake goes through.
        let skipping = options(port, security).danger_skip_cert_verification(true);
        Smtp::new(skipping).unwrap().send(&mail()).await.unwrap();
        let other_name = SmtpOptions::new("other.example.com", "noreply@example.com")
            .port(port)
            .security(security)
            .connect_to("127.0.0.1")
            .danger_skip_cert_verification(true);
        Smtp::new(other_name).unwrap().send(&mail()).await.unwrap();
        assert_eq!(inbox.lock().unwrap().len(), 2, "{security:?}");

        // Together with a root certificate, skipping wins: this one is for another CA.
        let both = SmtpOptions::new("other.example.com", "noreply@example.com")
            .port(port)
            .security(security)
            .connect_to("127.0.0.1")
            .root_certificate(CA_PEM)
            .danger_skip_cert_verification(true);
        Smtp::new(both).unwrap().send(&mail()).await.unwrap();
        assert_eq!(inbox.lock().unwrap().len(), 3, "{security:?}");
    }
}

#[tokio::test]
async fn skipping_the_verification_does_not_make_a_plain_server_a_tls_one() {
    // A port that speaks plain SMTP is still `MAIL_TLS` for a TLS handshake, verified or not.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        while let Ok((tcp, _)) = listener.accept().await {
            tokio::spawn(session(Box::new(tcp), None, true, Inbox::default()));
        }
    });
    let wrapper = SmtpOptions::new("localhost", "noreply@example.com")
        .port(port)
        .security(Security::Tls)
        .danger_skip_cert_verification(true);
    let e = Smtp::new(wrapper).unwrap().send(&mail()).await.unwrap_err();
    assert_eq!(
        (e.kind.as_str(), e.code, e.retryable),
        ("MAIL_TLS", 502, false),
        "{e:?}"
    );
    // And a server without STARTTLS is refused for it too.
    let starttls = SmtpOptions::new("localhost", "noreply@example.com")
        .port(port)
        .danger_skip_cert_verification(true);
    let e = Smtp::new(starttls)
        .unwrap()
        .send(&mail())
        .await
        .unwrap_err();
    assert_eq!(
        (e.kind.as_str(), e.code, e.retryable),
        ("MAIL_TLS", 502, false),
        "{e:?}"
    );
}

#[tokio::test]
#[ignore = "needs a CA and a server certificate, see tests/README.md"]
async fn a_trusted_ca_does_not_make_a_certificate_valid_for_another_name() {
    for (security, implicit) in [(Security::Tls, true), (Security::StartTls, false)] {
        let (port, inbox) = tls_server(implicit).await;
        let options = SmtpOptions::new("other.example.com", "noreply@example.com")
            .port(port)
            .security(security)
            .connect_to("127.0.0.1")
            .root_certificate(read_ca());
        refused(&Smtp::new(options).unwrap(), "not valid for name").await;
        assert!(inbox.lock().unwrap().is_empty());
    }
}
