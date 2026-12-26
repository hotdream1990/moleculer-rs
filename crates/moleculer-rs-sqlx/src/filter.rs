// A WHERE built at run time. The text of each condition is `&'static str` (or built by you from a
// `Param`, with `and_with`), so a value from a request does not get into the SQL by accident;
// values are binds with their own types.

use std::fmt;

use moleculer_rs_core::{Error, Result};
use sqlx::{Arguments, Encode, Postgres, Type, postgres::PgArguments};

/// The `$n` of a bound value, to put in the SQL text: `format!(" LIMIT {}", filter.bind(10))`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Param(pub usize);

impl Param {
    /// The number `n` of `$n`.
    pub fn index(self) -> usize {
        self.0
    }
}

impl fmt::Display for Param {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "${}", self.0)
    }
}

/// Conditions joined with `AND` and the values they bind.
///
/// ```
/// use moleculer_rs_sqlx::Filter;
///
/// let (title, level): (Option<String>, Option<i32>) = (Some("%rust%".into()), None);
/// let mut filter = Filter::new();
/// filter.and_raw("deleted_at IS NULL");
/// // `{}` becomes `$n`; a template may use it twice, the value is bound once.
/// filter.and_opt("(lower(title) LIKE {} OR lower(summary) LIKE {})", title);
/// filter.and_opt("level = {}", level);
/// let limit = filter.bind(20_i64);
/// assert_eq!(
///     filter.where_sql(),
///     " WHERE deleted_at IS NULL AND (lower(title) LIKE $1 OR lower(summary) LIKE $1)"
/// );
/// assert_eq!(limit.to_string(), "$2");
/// ```
#[derive(Default)]
pub struct Filter {
    conds: Vec<String>,
    args: PgArguments,
    count: usize,
    failed: Option<String>,
}

impl std::fmt::Debug for Filter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Filter")
            .field("conditions", &self.conds)
            .finish_non_exhaustive()
    }
}

impl Filter {
    /// An empty filter.
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds `template` with each `{}` replaced by the `$n` of `value`. Every `{}` is the same
    /// value, so `BETWEEN {} AND {}` needs two calls; a literal `{}` in the text cannot be kept.
    pub fn and<T>(&mut self, template: &'static str, value: T) -> &mut Self
    where
        T: for<'q> Encode<'q, Postgres> + Type<Postgres> + Send + 'static,
    {
        let param = self.bind(value).to_string();
        self.conds.push(template.replace("{}", &param));
        self
    }

    /// Like [`and`](Self::and), and nothing when `value` is `None`.
    pub fn and_opt<T>(&mut self, template: &'static str, value: Option<T>) -> &mut Self
    where
        T: for<'q> Encode<'q, Postgres> + Type<Postgres> + Send + 'static,
    {
        match value {
            Some(value) => self.and(template, value),
            None => self,
        }
    }

    /// Binds `value` and adds the condition `text` builds from its [`Param`], for text that needs
    /// the `$n` somewhere `{}` cannot go, or that another function builds:
    /// `filter.and_with(user_id, |p| format!("EXISTS (SELECT 1 FROM seen s WHERE s.user_id = {p})"))`.
    /// Keep request data out of what `text` returns: only the value is bound.
    pub fn and_with<T>(&mut self, value: T, text: impl FnOnce(Param) -> String) -> &mut Self
    where
        T: for<'q> Encode<'q, Postgres> + Type<Postgres> + Send + 'static,
    {
        let param = self.bind(value);
        self.conds.push(text(param));
        self
    }

    /// Adds a condition that binds nothing.
    pub fn and_raw(&mut self, cond: &'static str) -> &mut Self {
        self.conds.push(cond.to_owned());
        self
    }

    /// Binds a value and gives its `$n`, for the text before or after the `WHERE`.
    pub fn bind<T>(&mut self, value: T) -> Param
    where
        T: for<'q> Encode<'q, Postgres> + Type<Postgres> + Send + 'static,
    {
        if let Err(err) = self.args.add(value) {
            self.failed.get_or_insert_with(|| err.to_string());
        }
        self.count += 1;
        Param(self.count)
    }

    /// ` WHERE a AND b`, or an empty text when there is no condition.
    pub fn where_sql(&self) -> String {
        match self.conds.is_empty() {
            true => String::new(),
            false => format!(" WHERE {}", self.conds.join(" AND ")),
        }
    }

    /// The SQL (`head`, the `WHERE`, then `tail`) and the values bound, for
    /// `sqlx::query_with(sqlx::AssertSqlSafe(sql), args)` and `query_as_with`: sqlx 0.9 takes
    /// only a literal or an `AssertSqlSafe` string as SQL, and wrapping `sql` says that you have
    /// seen what went into `head` and `tail`. They are SQL text that is not checked: keep
    /// request data out of them (a column to sort by must come from a list of yours), and put
    /// values in with [`bind`](Self::bind).
    pub fn build(self, head: &str, tail: &str) -> Result<(String, PgArguments)> {
        if let Some(reason) = self.failed {
            return Err(Error::new(
                format!("Value cannot be bound: {reason}"),
                400,
                "DB_BIND_ERROR",
            ));
        }
        Ok((format!("{head}{}{tail}", self.where_sql()), self.args))
    }
}
