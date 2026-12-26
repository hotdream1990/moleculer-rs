//! Send e-mail over SMTP from a [moleculer-rs](https://github.com/hotdream1990/moleculer-rs)
//! service.
//!
//! It is a crate of its own: add `moleculer-rs-mail` next to `moleculer-rs`.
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
//! the worker; see the docs of the `moleculer-rs-outbox-sqlx` crate.
//!
//! A [`Mail`] can also have [more recipients](Mail::also_to), a [sender](Mail::from) of its
//! own, [`cc`](Mail::cc) and [`bcc`](Mail::bcc) addresses, extra
//! [headers](Mail::header) and [files](Mail::attach), attached or shown inside the HTML:
//!
//! ```
//! use moleculer_rs_mail::{Attachment, Mail};
//!
//! let logo: Vec<u8> = Vec::new(); // the bytes of the image
//! let mail = Mail::new("ann@example.org", "Invoice", "<img src=\"cid:logo\">", "Your invoice")
//!     .cc("Bob <bob@example.org>")
//!     .bcc("archive@example.org")
//!     .header("List-Unsubscribe", "<mailto:stop@example.com>")
//!     .attach(Attachment::new("invoice.pdf", b"%PDF".to_vec()).content_type("application/pdf"))
//!     .attach(Attachment::new("logo.png", logo).content_type("image/png").inline("logo"));
//! # let _ = mail;
//! ```

mod attachment;
mod mail;
mod message;
mod smtp;

pub use attachment::Attachment;
pub use mail::Mail;
pub use smtp::{Security, Smtp, SmtpOptions};
