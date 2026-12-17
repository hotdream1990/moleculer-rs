// A shared closure that settings can hold: cloneable, and printable for `#[derive(Debug)]`.

use std::{fmt, sync::Arc};

/// A user callback; build it with `Callback(Arc::new(|..| ..))`.
pub struct Callback<F: ?Sized>(pub Arc<F>);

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
