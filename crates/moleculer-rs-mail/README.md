# moleculer-rs-mail

Send e-mail over SMTP from a moleculer-rs service: timeouts, TLS, errors that say if a retry can help. A `Mail` has a recipient, cc, bcc, reply-to, extra headers, HTML and text bodies, and attached or inline files.

Errors say if a retry can help. A user or password the server does not accept is `MAIL_AUTH`, which is retryable.

Plugin crate of [moleculer-rs](https://github.com/hotdream1990/moleculer-rs): add it next to `moleculer-rs`.
