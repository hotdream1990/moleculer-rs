//! Send e-mail over SMTP from a [moleculer-rs](https://github.com/hotdream1990/moleculer-rs)
//! service.
//!
//! Use it through the `moleculer-rs` crate (`mail` feature).
//!
//! ```no_run
//! use moleculer_rs_mail::{Mail, Security, Smtp, SmtpOptions};
//!
//! # async fn demo() -> moleculer_rs_core::Result<()> {
//! let smtp = Smtp::new(
//!     SmtpOptions::new("smtp.example.com", "noreply@example.com")
//!         .security(Security::StartTls)
//!         .credentials("user", "secret")
//!         .from_name("Example"),
//! )?;
//! smtp.send(&Mail::new("ann@example.org", "Welcome", "<p>Hello</p>", "Hello")).await?;
//! # Ok(())
//! # }
//! ```
//!
//! An error says whether trying again can help: an address that is not valid or a recipient that
//! the server refuses for good is not [`retryable`](moleculer_rs_core::Error::retryable), a
//! connection that fails or a server that is busy is. To send from a durable queue, put a
//! [`Mail`] (it is `Serialize` and `Deserialize`) in an outbox and send it from the handler of
//! the worker; see the docs of the `outbox-sqlx` feature.

mod mail;
mod smtp;

pub use mail::Mail;
pub use smtp::{Security, Smtp, SmtpOptions};
