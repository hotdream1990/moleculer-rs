// How the table is laid out: the names of its columns, for a table that already exists.

/// The type of the id column. Messages carry the id as text whatever the type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum IdType {
    /// `bigint`, from an identity. The default.
    #[default]
    Bigint,
    /// `uuid`.
    Uuid,
    /// `text`.
    Text,
}

impl IdType {
    pub(crate) fn sql(self) -> &'static str {
        match self {
            Self::Bigint => "bigint",
            Self::Uuid => "uuid",
            Self::Text => "text",
        }
    }
}

/// The columns of the outbox table. The defaults are the names
/// [`Outbox::ensure_table`](crate::Outbox::ensure_table) creates; change the ones your own table
/// names differently, e.g. `Columns::new().id_type(IdType::Uuid).topic("kind").sent_at("sent_at")`.
///
/// A table of your own may have any other columns: they are yours to write when you insert, and
/// without a [`payload`](Self::payload) column the whole row is handed to the handler as the
/// payload (`to_jsonb` of the row).
#[derive(Debug, Clone)]
pub struct Columns {
    pub(crate) id: String,
    pub(crate) id_type: IdType,
    pub(crate) topic: String,
    pub(crate) payload: Option<String>,
    pub(crate) status: String,
    pub(crate) attempts: String,
    pub(crate) next_attempt_at: String,
    pub(crate) last_error: String,
    pub(crate) created_at: String,
    pub(crate) finished_at: String,
    pub(crate) stamp_only_sent: bool,
}

impl Default for Columns {
    fn default() -> Self {
        Self {
            id: "id".into(),
            id_type: IdType::Bigint,
            topic: "topic".into(),
            payload: Some("payload".into()),
            status: "status".into(),
            attempts: "attempts".into(),
            next_attempt_at: "next_attempt_at".into(),
            last_error: "last_error".into(),
            created_at: "created_at".into(),
            finished_at: "finished_at".into(),
            stamp_only_sent: false,
        }
    }
}

impl Columns {
    /// The default names.
    pub fn new() -> Self {
        Self::default()
    }

    /// The id column. Default `id`.
    #[must_use]
    pub fn id(mut self, name: &str) -> Self {
        self.id = identifier(name);
        self
    }

    /// The type of the id column. Default [`IdType::Bigint`].
    #[must_use]
    pub fn id_type(mut self, kind: IdType) -> Self {
        self.id_type = kind;
        self
    }

    /// The column with the topic of the message, a text column that a worker topic is matched
    /// against. Default `topic`.
    #[must_use]
    pub fn topic(mut self, name: &str) -> Self {
        self.topic = identifier(name);
        self
    }

    /// The jsonb column with the payload. Default `payload`.
    #[must_use]
    pub fn payload(mut self, name: &str) -> Self {
        self.payload = Some(identifier(name));
        self
    }

    /// The table has no payload column: its other columns are the payload, and the handler gets
    /// the row as a JSON object (uuids and times as text; it has the columns below too). Write
    /// the rows yourself with an `INSERT` in your transaction: [`Outbox::enqueue`](crate::Outbox::enqueue)
    /// and [`ensure_table`](crate::Outbox::ensure_table) need a payload column.
    #[must_use]
    pub fn row_as_payload(mut self) -> Self {
        self.payload = None;
        self
    }

    /// The status column: `pending`, `sending`, `sent`, `failed` or `skipped`. Default `status`.
    #[must_use]
    pub fn status(mut self, name: &str) -> Self {
        self.status = identifier(name);
        self
    }

    /// The column that counts the tries. Default `attempts`.
    #[must_use]
    pub fn attempts(mut self, name: &str) -> Self {
        self.attempts = identifier(name);
        self
    }

    /// The column with the time a message is due, a `timestamptz`. Default `next_attempt_at`.
    #[must_use]
    pub fn next_attempt_at(mut self, name: &str) -> Self {
        self.next_attempt_at = identifier(name);
        self
    }

    /// The column with the last error, a nullable text. Default `last_error`.
    #[must_use]
    pub fn last_error(mut self, name: &str) -> Self {
        self.last_error = identifier(name);
        self
    }

    /// The column with the time the message was written, a `timestamptz`. Default `created_at`.
    #[must_use]
    pub fn created_at(mut self, name: &str) -> Self {
        self.created_at = identifier(name);
        self
    }

    /// The nullable `timestamptz` column set when a message is `sent`, `skipped` or `failed`, and
    /// cleared when it is put back. Default `finished_at`.
    #[must_use]
    pub fn finished_at(mut self, name: &str) -> Self {
        self.finished_at = identifier(name);
        self.stamp_only_sent = false;
        self
    }

    /// Like [`finished_at`](Self::finished_at), for a column that only says when the message was
    /// sent: it stays empty for a message that is `skipped` or `failed`.
    #[must_use]
    pub fn sent_at(mut self, name: &str) -> Self {
        self.finished_at = identifier(name);
        self.stamp_only_sent = true;
        self
    }
}

/// Names go into SQL as they are.
pub(crate) fn identifier(name: &str) -> String {
    let valid = !name.is_empty()
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '.');
    assert!(valid, "'{name}' is not a plain identifier");
    name.to_owned()
}
