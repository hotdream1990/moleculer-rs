// Which messages to put back in the queue, with conditions of the app.

use std::time::Duration;

/// A request to put messages back in the queue; give it to
/// [`Outbox::requeue_where`](crate::Outbox::requeue_where). It takes the `failed` and `skipped`
/// messages created within a time (or of any age, see [`any_age`](Self::any_age)), narrowed by what
/// you add.
#[derive(Debug, Clone)]
pub struct Requeue {
    pub(crate) within: Option<Duration>,
    pub(crate) id: Option<String>,
    pub(crate) topic: Option<String>,
    pub(crate) pending_tried: bool,
    pub(crate) filters: Vec<(&'static str, Vec<String>)>,
}

impl Requeue {
    /// Messages created within `within`, so that an old backlog is not sent by mistake.
    pub fn within(within: Duration) -> Self {
        Self {
            within: Some(within),
            id: None,
            topic: None,
            pending_tried: false,
            filters: Vec::new(),
        }
    }

    /// Messages of any age. For a request that names one message ([`id`](Self::id)), or that is
    /// narrowed enough by [`filter`](Self::filter), where the age says nothing; without such a
    /// narrowing it brings back the whole backlog of failed messages.
    pub fn any_age() -> Self {
        Self {
            within: None,
            ..Self::within(Duration::ZERO)
        }
    }

    /// Only the message with this id (as text).
    #[must_use]
    pub fn id(mut self, id: impl Into<String>) -> Self {
        self.id = Some(id.into());
        self
    }

    /// Only the messages of this topic.
    #[must_use]
    pub fn topic(mut self, topic: impl Into<String>) -> Self {
        self.topic = Some(topic.into());
        self
    }

    /// Also the messages that are `pending` after a failed try (attempts above 0): they are tried
    /// again at once, with their attempts counted again, instead of after the wait of their retry.
    #[must_use]
    pub fn include_pending_tried(mut self) -> Self {
        self.pending_tried = true;
        self
    }

    /// Only the messages for which `condition` is true, on the row with the alias `o`, for example
    /// `.filter("o.tenant_id = $1::uuid", [tenant_id])`. The values are sent as text parameters,
    /// numbered from `$1` in each condition, so cast them (`$1::uuid`, `$1::int`) when the column
    /// is not text. Several calls are all required.
    ///
    /// The condition is a `&'static str` on purpose: it is put in SQL as it is, so it can only be a
    /// literal of your code; what comes from a user goes in the values.
    #[must_use]
    pub fn filter<V: Into<String>>(
        mut self,
        condition: &'static str,
        values: impl IntoIterator<Item = V>,
    ) -> Self {
        self.filters
            .push((condition, values.into_iter().map(Into::into).collect()));
        self
    }
}

/// Renumbers the placeholders `$1`, `$2`, ... of `sql` by adding `by`, and returns the highest
/// number it found (0 when there is none).
pub(crate) fn shift_placeholders(sql: &str, by: usize) -> (String, usize) {
    let mut out = String::with_capacity(sql.len() + 4);
    let mut highest = 0;
    let mut chars = sql.chars().peekable();
    while let Some(c) = chars.next() {
        out.push(c);
        if c != '$' {
            continue;
        }
        let mut digits = String::new();
        while let Some(d) = chars.peek().filter(|d| d.is_ascii_digit()) {
            digits.push(*d);
            chars.next();
        }
        match digits.parse::<usize>() {
            Ok(n) if n > 0 => {
                highest = highest.max(n);
                out.push_str(&(n + by).to_string());
            }
            _ => out.push_str(&digits),
        }
    }
    (out, highest)
}
