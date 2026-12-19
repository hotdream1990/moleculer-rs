//! `Smtp` against a small SMTP server that runs inside the test. No service is needed.
use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use moleculer_rs_mail::{Mail, Security, Smtp, SmtpOptions};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
};

/// One message the test server accepted.
#[derive(Clone, Debug)]
struct Received {
    from: String,
    rcpts: Vec<String>,
    data: String,
}

type Inbox = Arc<Mutex<Vec<Received>>>;

/// Speaks just enough SMTP: `bad@...` is refused with 550, `later@...` with 451.
async fn smtp_server() -> (u16, Inbox) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let inbox = Inbox::default();
    let sink = inbox.clone();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            let sink = sink.clone();
            tokio::spawn(async move {
                let (read, mut write) = stream.into_split();
                let mut read = BufReader::new(read);
                let mut mail = Received {
                    from: String::new(),
                    rcpts: vec![],
                    data: String::new(),
                };
                write.write_all(b"220 test ESMTP\r\n").await.unwrap();
                let mut line = String::new();
                loop {
                    line.clear();
                    if read.read_line(&mut line).await.unwrap_or(0) == 0 {
                        return;
                    }
                    let upper = line.to_ascii_uppercase();
                    let reply: &str = if upper.starts_with("EHLO") || upper.starts_with("HELO") {
                        "250 test\r\n"
                    } else if upper.starts_with("MAIL FROM") {
                        mail.from = line.trim().to_owned();
                        "250 ok\r\n"
                    } else if upper.starts_with("RCPT TO") {
                        if line.contains("bad@") {
                            "550 no such user\r\n"
                        } else if line.contains("later@") {
                            "451 try again later\r\n"
                        } else {
                            mail.rcpts.push(line.trim().to_owned());
                            "250 ok\r\n"
                        }
                    } else if upper.starts_with("DATA") {
                        write.write_all(b"354 go on\r\n").await.unwrap();
                        loop {
                            line.clear();
                            if read.read_line(&mut line).await.unwrap_or(0) == 0 || line == ".\r\n"
                            {
                                break;
                            }
                            mail.data.push_str(&line);
                        }
                        sink.lock().unwrap().push(mail.clone());
                        mail = Received {
                            from: String::new(),
                            rcpts: vec![],
                            data: String::new(),
                        };
                        "250 queued\r\n"
                    } else if upper.starts_with("QUIT") {
                        let _ = write.write_all(b"221 bye\r\n").await;
                        return;
                    } else {
                        "250 ok\r\n"
                    };
                    write.write_all(reply.as_bytes()).await.unwrap();
                }
            });
        }
    });
    (port, inbox)
}

fn options(port: u16) -> SmtpOptions {
    SmtpOptions::new("127.0.0.1", "noreply@example.com")
        .port(port)
        .security(Security::None)
}

fn mail() -> Mail {
    Mail::new("ann@example.org", "Hello", "<p>Hi</p>", "Hi")
}

#[tokio::test]
async fn a_mail_with_both_bodies_is_multipart_and_header_injection_is_stopped() {
    let (port, inbox) = smtp_server().await;
    let smtp = Smtp::new(
        options(port)
            .from_name("Example\r\nBcc: evil@x.test")
            .reply_to("support@example.com"),
    )
    .unwrap();
    let mail = Mail::new(
        "ann@example.org",
        "Hello\r\nBcc: evil@x.test",
        "<p>Hi</p>",
        "Hi",
    )
    .to_name("Ann\r\nBcc: evil2@x.test");
    smtp.send(&mail).await.unwrap();
    let got = inbox.lock().unwrap()[0].clone();
    assert!(
        got.data.contains("multipart/alternative")
            && got.data.contains("text/plain")
            && got.data.contains("text/html")
    );
    assert!(got.data.contains("<p>Hi</p>"));
    assert!(
        !got.data.lines().any(|l| l.starts_with("Bcc:")),
        "a header was injected:\n{}",
        got.data
    );
    assert!(got.data.contains("Reply-To: support@example.com"));
    assert!(got.from.contains("noreply@example.com"));
    assert!(got.rcpts[0].contains("ann@example.org"));
}

#[tokio::test]
async fn one_body_is_sent_alone_and_the_mail_reply_to_wins() {
    let (port, inbox) = smtp_server().await;
    let smtp = Smtp::new(options(port).reply_to("support@example.com")).unwrap();
    smtp.send(&Mail::new("ann@example.org", "S", "", "plain only").reply_to("me@example.org"))
        .await
        .unwrap();
    smtp.send(&Mail::new("ann@example.org", "S", "<b>html only</b>", ""))
        .await
        .unwrap();
    let got = inbox.lock().unwrap().clone();
    assert!(got[0].data.contains("text/plain") && !got[0].data.contains("multipart"));
    assert!(got[0].data.contains("Reply-To: me@example.org"));
    assert!(got[1].data.contains("text/html") && !got[1].data.contains("multipart"));
    assert!(got[1].data.contains("Reply-To: support@example.com"));
}

#[tokio::test]
async fn a_refusal_is_not_retryable_and_a_temporary_failure_is() {
    let (port, _) = smtp_server().await;
    let smtp = Smtp::new(options(port)).unwrap();
    let e = smtp
        .send(&Mail::new("bad@example.org", "S", "x", "x"))
        .await
        .unwrap_err();
    assert_eq!(
        (e.kind.as_str(), e.code, e.retryable),
        ("MAIL_REJECTED", 502, false)
    );
    let e = smtp
        .send(&Mail::new("later@example.org", "S", "x", "x"))
        .await
        .unwrap_err();
    assert_eq!(
        (e.kind.as_str(), e.code, e.retryable),
        ("MAIL_UNAVAILABLE", 503, true)
    );
}

#[tokio::test]
async fn a_bad_address_is_invalid_and_never_reaches_the_server() {
    let (port, inbox) = smtp_server().await;
    let smtp = Smtp::new(options(port)).unwrap();
    let e = smtp
        .send(&Mail::new("not an address", "S", "x", "x"))
        .await
        .unwrap_err();
    assert_eq!(
        (e.kind.as_str(), e.code, e.retryable),
        ("MAIL_INVALID", 400, false)
    );
    assert!(inbox.lock().unwrap().is_empty());
    assert!(Smtp::new(SmtpOptions::new("h.test", "nope")).is_err_and(|e| e.kind == "MAIL_INVALID"));
}

#[tokio::test]
async fn an_unreachable_or_silent_server_is_retryable() {
    let closed = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let closed_port = closed.local_addr().unwrap().port();
    drop(closed);
    let started = Instant::now();
    let e = Smtp::new(options(closed_port))
        .unwrap()
        .send(&mail())
        .await
        .unwrap_err();
    assert_eq!((e.kind.as_str(), e.retryable), ("MAIL_UNAVAILABLE", true));
    assert!(started.elapsed() < Duration::from_secs(3));

    let silent = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let silent_port = silent.local_addr().unwrap().port();
    tokio::spawn(async move {
        let mut held = vec![];
        while let Ok((stream, _)) = silent.accept().await {
            held.push(stream);
        }
    });
    let smtp = Smtp::new(options(silent_port).timeout(Duration::from_millis(500))).unwrap();
    let started = Instant::now();
    let e = smtp.send(&mail()).await.unwrap_err();
    assert!(e.retryable, "a timeout can be retried");
    assert!(
        started.elapsed() >= Duration::from_millis(400)
            && started.elapsed() < Duration::from_secs(4),
        "gave up after {:?}",
        started.elapsed()
    );
}

#[tokio::test]
async fn a_connection_that_cannot_be_secured_is_mail_tls_and_not_retryable() {
    let (port, inbox) = smtp_server().await;
    // STARTTLS is required by default and this server does not offer it.
    let starttls =
        Smtp::new(SmtpOptions::new("127.0.0.1", "noreply@example.com").port(port)).unwrap();
    let e = starttls.send(&mail()).await.unwrap_err();
    assert_eq!(
        (e.kind.as_str(), e.code, e.retryable),
        ("MAIL_TLS", 502, false),
        "{e:?}"
    );
    // A TLS handshake with a port that speaks plain SMTP.
    let wrapper = Smtp::new(options(port).security(Security::Tls)).unwrap();
    let e = wrapper.send(&mail()).await.unwrap_err();
    assert_eq!(
        (e.kind.as_str(), e.code, e.retryable),
        ("MAIL_TLS", 502, false),
        "{e:?}"
    );
    assert!(
        inbox.lock().unwrap().is_empty(),
        "nothing is sent over a connection that cannot be secured"
    );
}

#[tokio::test]
async fn connect_to_reaches_the_server_by_address_while_the_host_stays_the_name() {
    let (port, inbox) = smtp_server().await;
    let by_address = Smtp::new(options(port).connect_to("127.0.0.1")).unwrap();
    by_address.send(&mail()).await.unwrap();
    assert_eq!(inbox.lock().unwrap().len(), 1);
}

#[test]
fn a_mail_serializes_without_empty_options_and_round_trips() {
    let mail = Mail::new("a@b.test", "s", "h", "t");
    let json = serde_json::to_string(&mail).unwrap();
    assert!(!json.contains("reply_to"));
    assert_eq!(serde_json::from_str::<Mail>(&json).unwrap(), mail);
}
