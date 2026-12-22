// What a handler is given and what it says of it.

use moleculer_rs_core::Value;

use crate::columns::identifier;

/// A message the worker is delivering. The worker makes it; [`new`](Self::new) is for testing a
/// handler.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Message {
    /// Its id in the table, as text.
    pub id: String,
    /// The topic it was enqueued with.
    pub topic: String,
    /// The payload it was enqueued with; for a table with
    /// [`Columns::row_as_payload`](crate::Columns::row_as_payload), its row as a JSON object.
    pub payload: Value,
    /// How many times it is being delivered, this one included: 1 the first time.
    pub attempt: i32,
}

impl Message {
    /// A first delivery.
    pub fn new(id: impl Into<String>, topic: impl Into<String>, payload: impl Into<Value>) -> Self {
        Self {
            id: id.into(),
            topic: topic.into(),
            payload: payload.into(),
            attempt: 1,
        }
    }

    /// Sets [`attempt`](Self::attempt).
    #[must_use]
    pub fn with_attempt(mut self, attempt: i32) -> Self {
        self.attempt = attempt;
        self
    }
}

/// A column to clear when a message is marked, and what it is left with. The value must be one
/// the column accepts: see the constructors. A column that cannot be cleared this way is logged as
/// an error, and the message is marked all the same, so that it is not delivered again.
///
/// # Panics
///
/// The constructors panic if a name has anything but letters, digits, `_` and `.`: it is put in
/// SQL as it is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Clear {
    pub(crate) column: String,
    pub(crate) value: &'static str,
}

impl Clear {
    /// Sets the column to `NULL`; for a nullable column of any type.
    pub fn null(column: impl AsRef<str>) -> Self {
        Self::to(column, "NULL")
    }

    /// Sets the column to its `DEFAULT`; for the `payload` of the table of
    /// [`Outbox::ensure_table`](crate::Outbox::ensure_table) that is `{}`.
    pub fn default_value(column: impl AsRef<str>) -> Self {
        Self::to(column, "DEFAULT")
    }

    /// Sets the column to an SQL expression, for a `NOT NULL` column without a default: `"''"`
    /// for text, `"'{}'"` for `jsonb`. It is a `&'static str` on purpose: it is put in SQL as it
    /// is, so it can only be a literal of your code.
    pub fn to(column: impl AsRef<str>, value: &'static str) -> Self {
        Self {
            column: identifier(column.as_ref()),
            value,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Outcome {
    Sent,
    Skip(String),
    Fail(String),
}

/// What a handler says of a message it did not fail on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Delivery {
    pub(crate) outcome: Outcome,
    pub(crate) clear: Vec<Clear>,
}

impl Delivery {
    fn of(outcome: Outcome) -> Self {
        Self {
            outcome,
            clear: Vec::new(),
        }
    }

    /// Delivered; it is marked `sent`.
    pub fn sent() -> Self {
        Self::of(Outcome::Sent)
    }

    /// Not to be delivered, and not an error (for example a link that has expired); it is marked
    /// `skipped` with this reason, and [`Outbox::requeue`](crate::Outbox::requeue) can bring it
    /// back.
    pub fn skip(reason: impl Into<String>) -> Self {
        Self::of(Outcome::Skip(reason.into()))
    }

    /// Failed for good, so trying again is no use (a recipient that does not exist); it is marked
    /// `failed` with this reason and not tried again until
    /// [`Outbox::requeue`](crate::Outbox::requeue).
    pub fn fail(reason: impl Into<String>) -> Self {
        Self::of(Outcome::Fail(reason.into()))
    }

    /// Also clears these columns in the same `UPDATE` that marks the message: a mail that was
    /// sent need not keep its body. For a skipped message the columns of
    /// [`Worker::clear_on_skip`](crate::Worker::clear_on_skip) are cleared too.
    ///
    /// ```
    /// use moleculer_rs_outbox_sqlx::{Clear, Delivery};
    ///
    /// // The default table: `payload` goes back to `{}`.
    /// let delivery = Delivery::sent().clear([Clear::default_value("payload")]);
    /// ```
    #[must_use]
    pub fn clear(mut self, columns: impl IntoIterator<Item = Clear>) -> Self {
        self.clear.extend(columns);
        self
    }
}
