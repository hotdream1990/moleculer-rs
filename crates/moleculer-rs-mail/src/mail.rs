use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::attachment::Attachment;

/// A message: who gets it, its subject and its body as HTML and as plain text. The sender comes
/// from the [`Smtp`](crate::Smtp) that sends it, unless [`from`](Self::from) says otherwise.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Mail {
    /// Address of the recipient.
    pub to: String,
    /// Name shown for the recipient.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub to_name: Option<String>,
    /// More recipients next to [`to`](Self::to), written as [`cc`](Self::cc).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub also_to: Vec<String>,
    /// Sender of this message, written as [`cc`](Self::cc); overrides the address and name of the
    /// [`Smtp`](crate::Smtp). The server has to allow sending from it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from: Option<String>,
    /// Subject; line breaks are replaced by spaces.
    pub subject: String,
    /// HTML body. With `text` empty, the message is HTML only.
    pub html: String,
    /// Plain text body. With `html` empty, the message is text only.
    pub text: String,
    /// Address replies go to; overrides the one of the [`Smtp`](crate::Smtp).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply_to: Option<String>,
    /// Addresses that get a copy, each `ann@example.org` or `Ann <ann@example.org>`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub cc: Vec<String>,
    /// Addresses that get a copy the other recipients do not see; written as [`cc`](Self::cc).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub bcc: Vec<String>,
    /// Extra headers, such as `List-Unsubscribe`. A header that the other fields or the
    /// [`Smtp`](crate::Smtp) set (`From`, `To`, `Subject`, `Content-Type`, …) is refused.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub headers: BTreeMap<String, String>,
    /// Files sent with the message.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attachments: Vec<Attachment>,
}

impl Mail {
    /// A message with both bodies.
    pub fn new(
        to: impl Into<String>,
        subject: impl Into<String>,
        html: impl Into<String>,
        text: impl Into<String>,
    ) -> Self {
        Self {
            to: to.into(),
            subject: subject.into(),
            html: html.into(),
            text: text.into(),
            ..Self::default()
        }
    }

    /// Sets the name shown for the recipient.
    #[must_use]
    pub fn to_name(mut self, name: impl Into<String>) -> Self {
        self.to_name = Some(name.into());
        self
    }

    /// Adds a recipient.
    #[must_use]
    pub fn also_to(mut self, address: impl Into<String>) -> Self {
        self.also_to.push(address.into());
        self
    }

    /// Sets the sender of this message.
    #[must_use]
    pub fn from(mut self, address: impl Into<String>) -> Self {
        self.from = Some(address.into());
        self
    }

    /// Sets the address replies go to.
    #[must_use]
    pub fn reply_to(mut self, address: impl Into<String>) -> Self {
        self.reply_to = Some(address.into());
        self
    }

    /// Adds an address that gets a copy.
    #[must_use]
    pub fn cc(mut self, address: impl Into<String>) -> Self {
        self.cc.push(address.into());
        self
    }

    /// Adds an address that gets a hidden copy.
    #[must_use]
    pub fn bcc(mut self, address: impl Into<String>) -> Self {
        self.bcc.push(address.into());
        self
    }

    /// Sets an extra header; see [`headers`](Self::headers).
    #[must_use]
    pub fn header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.insert(name.into(), value.into());
        self
    }

    /// Adds a file.
    #[must_use]
    pub fn attach(mut self, attachment: Attachment) -> Self {
        self.attachments.push(attachment);
        self
    }
}
