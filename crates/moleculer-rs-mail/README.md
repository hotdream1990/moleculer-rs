# moleculer-rs-mail

Send e-mail over SMTP from a moleculer-rs service: timeouts, TLS, errors that say if a retry can help. A `Mail` has one or more recipients, a sender of its own if wanted, cc, bcc, reply-to, extra headers, HTML and text bodies, and attached or inline files.

```rust
use moleculer_rs_mail::Mail;

let mail = Mail::new("ann@example.org", "News", "<p>Hi</p>", "Hi")
    .also_to("Bob <bob@example.org>")
    .from("Support <support@example.com>"); // instead of the sender of `SmtpOptions`
```

Errors say if a retry can help. A user or password the server does not accept is `MAIL_AUTH`, which is retryable.

Plugin crate of [moleculer-rs](https://github.com/hotdream1990/moleculer-rs): add it next to `moleculer-rs`.
