// Turns a [`Mail`] into the MIME message that is sent.

use lettre::{
    Message,
    message::{
        Attachment as MimeAttachment, Mailbox, MessageBuilder, MultiPart, MultiPartBuilder,
        SinglePart,
        header::{ContentType, HeaderName, HeaderValue},
    },
};
use moleculer_rs_core::{Error, Result};

use crate::{attachment::Attachment, mail::Mail, smtp::invalid};

/// Headers set from the other fields: an extra header must not replace them, and `To`, `Cc` and
/// `Bcc` also say who gets the message.
const RESERVED: [&str; 12] = [
    "from",
    "sender",
    "to",
    "cc",
    "bcc",
    "reply-to",
    "subject",
    "date",
    "mime-version",
    "content-type",
    "content-transfer-encoding",
    "content-disposition",
];

/// The body so far: the text, then wrapped once for the inline files and once for the others.
enum Body {
    Single(SinglePart),
    Multi(MultiPart),
}

impl Body {
    /// This body followed by `files`, in a multipart of the given kind.
    fn with(self, kind: MultiPartBuilder, files: &[&Attachment]) -> Result<Self> {
        if files.is_empty() {
            return Ok(self);
        }
        let mut multipart = match self {
            Self::Single(body) => kind.singlepart(body),
            Self::Multi(body) => kind.multipart(body),
        };
        for file in files {
            multipart = multipart.singlepart(part(file)?);
        }
        Ok(Self::Multi(multipart))
    }
}

pub(crate) fn build(from: &Mailbox, reply_to: Option<&Mailbox>, mail: &Mail) -> Result<Message> {
    let from = match mail.from.as_deref() {
        Some(address) => named_mailbox(address)?,
        None => from.clone(),
    };
    let mut builder = Message::builder()
        .from(from)
        .to(mailbox(mail.to_name.as_deref(), &mail.to)?)
        .subject(mail.subject.replace(['\r', '\n'], " "));
    for address in &mail.also_to {
        builder = builder.to(named_mailbox(address)?);
    }
    for address in &mail.cc {
        builder = builder.cc(named_mailbox(address)?);
    }
    for address in &mail.bcc {
        builder = builder.bcc(named_mailbox(address)?);
    }
    let reply_to = match mail.reply_to.as_deref() {
        Some(address) => Some(mailbox(None, address)?),
        None => reply_to.cloned(),
    };
    if let Some(reply_to) = reply_to {
        builder = builder.reply_to(reply_to);
    }
    builder = extra_headers(builder, mail)?;

    let (inline, files): (Vec<_>, Vec<_>) = mail
        .attachments
        .iter()
        .partition(|file| file.content_id.is_some());
    let body = text_body(mail)
        .with(MultiPart::related(), &inline)?
        .with(MultiPart::mixed(), &files)?;
    let built = match body {
        Body::Single(body) => builder.singlepart(body),
        Body::Multi(body) => builder.multipart(body),
    };
    built.map_err(|err| invalid(format!("Cannot build the message: {err}")))
}

fn text_body(mail: &Mail) -> Body {
    let single =
        |kind, text: &str| Body::Single(SinglePart::builder().header(kind).body(text.to_owned()));
    match (mail.html.is_empty(), mail.text.is_empty()) {
        (false, false) => Body::Multi(MultiPart::alternative_plain_html(
            mail.text.clone(),
            mail.html.clone(),
        )),
        (false, true) => single(ContentType::TEXT_HTML, &mail.html),
        (true, _) => single(ContentType::TEXT_PLAIN, &mail.text),
    }
}

fn part(file: &Attachment) -> Result<SinglePart> {
    let kind = file
        .content_type
        .as_deref()
        .unwrap_or("application/octet-stream");
    let kind = ContentType::parse(kind)
        .map_err(|err| invalid(format!("'{kind}' is not a valid content type: {err}")))?;
    let name = one_line(&file.filename);
    let mime = match &file.content_id {
        Some(id) => MimeAttachment::new_inline_with_name(one_line(id), name),
        None => MimeAttachment::new(name),
    };
    Ok(mime.body(file.content.clone(), kind))
}

fn extra_headers(mut builder: MessageBuilder, mail: &Mail) -> Result<MessageBuilder> {
    for (name, value) in &mail.headers {
        if RESERVED.iter().any(|r| name.eq_ignore_ascii_case(r)) {
            return Err(invalid(format!(
                "The header '{name}' cannot be set as an extra header"
            )));
        }
        let header = HeaderName::new_from_ascii(name.clone())
            .map_err(|_| invalid(format!("'{name}' is not a valid header name")))?;
        builder = builder.raw_header(HeaderValue::new(header, one_line(value)));
    }
    Ok(builder)
}

/// Line breaks and other control characters would start a new header: they become spaces.
fn one_line(text: &str) -> String {
    text.replace(|c: char| c.is_control(), " ")
}

pub(crate) fn mailbox(name: Option<&str>, address: &str) -> Result<Mailbox> {
    let parsed = address.trim().parse().map_err(|err| bad(address, &err))?;
    let name = name
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .map(one_line);
    Ok(Mailbox::new(name, parsed))
}

/// An address that may carry its name: `Ann <ann@example.org>`.
fn named_mailbox(text: &str) -> Result<Mailbox> {
    let parsed: Mailbox = text.trim().parse().map_err(|err| bad(text, &err))?;
    Ok(Mailbox::new(
        parsed.name.as_deref().map(one_line),
        parsed.email,
    ))
}

fn bad(address: &str, err: &dyn std::fmt::Display) -> Error {
    invalid(format!("'{address}' is not a valid address: {err}"))
}
