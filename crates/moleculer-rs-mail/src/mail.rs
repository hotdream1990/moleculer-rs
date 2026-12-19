use serde::{Deserialize, Serialize};

/// A message: who gets it, its subject and its body as HTML and as plain text. The sender comes
/// from the [`Smtp`](crate::Smtp) that sends it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Mail {
    /// Address of the recipient.
    pub to: String,
    /// Name shown for the recipient.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub to_name: Option<String>,
    /// Subject; line breaks are replaced by spaces.
    pub subject: String,
    /// HTML body. With `text` empty, the message is HTML only.
    pub html: String,
    /// Plain text body. With `html` empty, the message is text only.
    pub text: String,
    /// Address replies go to; overrides the one of the [`Smtp`](crate::Smtp).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply_to: Option<String>,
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

    /// Sets the address replies go to.
    #[must_use]
    pub fn reply_to(mut self, address: impl Into<String>) -> Self {
        self.reply_to = Some(address.into());
        self
    }
}
