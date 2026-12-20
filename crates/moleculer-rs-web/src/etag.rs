// Ported from moleculer-web `generateETag` and the `etag` package.

use std::sync::Arc;

use base64::{Engine, engine::general_purpose::STANDARD};
use sha1::{Digest, Sha1};

/// A function that makes the `ETag` of a response body.
pub type EtagFn = Arc<dyn Fn(&[u8]) -> String + Send + Sync>;

/// How the `ETag` header of a response is made (moleculer-web's `etag` option).
#[derive(Clone, Default)]
#[non_exhaustive]
pub enum Etag {
    /// No `ETag` is added. The default.
    #[default]
    Off,
    /// `true` or `"weak"`: a weak tag, `W/"<length>-<sha1>"`.
    Weak,
    /// `"strong"`: the same tag without `W/`.
    Strong,
    /// A custom function, called with the body.
    Custom(EtagFn),
}

impl Etag {
    /// A custom tag function.
    pub fn custom(f: impl Fn(&[u8]) -> String + Send + Sync + 'static) -> Self {
        Self::Custom(Arc::new(f))
    }

    /// The tag of `body`, or `None` when tags are off.
    pub(crate) fn generate(&self, body: &[u8]) -> Option<String> {
        match self {
            Self::Off => None,
            Self::Custom(f) => Some(f(body)),
            Self::Weak => Some(format!("W/{}", entity_tag(body))),
            Self::Strong => Some(entity_tag(body)),
        }
    }
}

/// `"<length in hex>-<first 27 chars of the base64 SHA-1>"`.
fn entity_tag(body: &[u8]) -> String {
    let hash = STANDARD.encode(Sha1::digest(body));
    format!("\"{:x}-{}\"", body.len(), &hash[..27])
}
