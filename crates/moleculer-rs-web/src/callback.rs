// A shared closure that settings can hold: cloneable, and printable for `#[derive(Debug)]`.

use std::{fmt, sync::Arc};

/// A user callback; build it with `Callback::new(Arc::new(|..| ..))`.
pub struct Callback<F: ?Sized>(pub(crate) Arc<F>);

impl<F: ?Sized> Callback<F> {
    /// Wraps a shared closure.
    pub fn new(inner: Arc<F>) -> Self {
        Self(inner)
    }
}

impl<F: ?Sized> Clone for Callback<F> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<F: ?Sized> fmt::Debug for Callback<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("<callback>")
    }
}
