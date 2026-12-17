// Character sets of the JS regex engine: classes, \d \w \s, case folding and \p{..}.

use super::js;

/// What a character class holds: ranges and the escapes `\d \w \s \p{..}` with their negation.
#[derive(Clone)]
pub(super) enum Item {
    Range(u32, u32),
    Digit(bool),
    Word(bool),
    Space(bool),
    Prop(Prop, bool),
}

/// A `\p{..}` property, built from the character classes of Rust's standard library, so
/// `L`, `Lu` and `Ll` are exact except for a few marks and symbols that Unicode also calls
/// alphabetic, upper or lower case.
#[derive(Clone, Copy)]
pub(super) enum Prop {
    Any,
    Ascii,
    Alphabetic,
    Letter,
    Upper,
    Lower,
    Number,
    Space,
    Control,
}

#[derive(Clone)]
pub(super) struct Class {
    pub(super) negated: bool,
    pub(super) items: Vec<Item>,
}

/// How case-insensitive matching and `\w` behave: the `i` and `u` flags.
#[derive(Clone, Copy)]
pub(super) struct Mode {
    pub(super) icase: bool,
    pub(super) unicode: bool,
}

pub(super) fn is_line_end(c: u32) -> bool {
    matches!(c, 0x0A | 0x0D | 0x2028 | 0x2029)
}

pub(super) fn is_space(c: u32) -> bool {
    char::from_u32(c).is_some_and(js::is_js_space) || is_line_end(c)
}

/// `\w`; with the `i` and `u` flags it also holds U+017F and U+212A, which fold into letters.
pub(super) fn is_word(c: u32, mode: Mode) -> bool {
    let ascii = c < 128 && ((c as u8).is_ascii_alphanumeric() || c == 0x5F);
    ascii || (mode.icase && mode.unicode && matches!(c, 0x17F | 0x212A))
}

fn single<I: Iterator<Item = char>>(mut it: I) -> Option<char> {
    let first = it.next()?;
    it.next().is_none().then_some(first)
}

fn upper(c: char) -> Option<char> {
    single(c.to_uppercase())
}

fn lower(c: char) -> Option<char> {
    single(c.to_lowercase())
}

/// The spec's Canonicalize: what two characters must share to match under the `i` flag.
pub(super) fn canon(c: u32, mode: Mode) -> u32 {
    if c < 128 {
        let ascii = c as u8;
        return match mode.unicode {
            true => u32::from(ascii.to_ascii_lowercase()),
            false => u32::from(ascii.to_ascii_uppercase()),
        };
    }
    let Some(ch) = char::from_u32(c) else {
        return c;
    };
    if mode.unicode {
        // Simple case folding; the Turkish i has none.
        if matches!(c, 0x130 | 0x131) {
            return c;
        }
        let folded = upper(ch).map_or(ch, |u| lower(u).unwrap_or(u));
        return u32::from(folded);
    }
    match upper(ch) {
        Some(u) if (u as u32) >= 128 || c < 128 => u32::from(u),
        _ => c,
    }
}

/// Characters that canonicalize like `c`, `c` first.
fn orbit(c: u32, mode: Mode) -> impl Iterator<Item = u32> {
    let mut found = [c; 6];
    let mut n = 1;
    let key = canon(c, mode);
    let mut add = |x: u32| {
        if n < found.len() && !found[..n].contains(&x) && canon(x, mode) == key {
            found[n] = x;
            n += 1;
        }
    };
    if let Some(ch) = char::from_u32(c) {
        let (up, low) = (upper(ch), lower(ch));
        for x in [up, low, up.and_then(lower), low.and_then(upper)]
            .into_iter()
            .flatten()
        {
            add(u32::from(x));
        }
    }
    if mode.unicode {
        // Characters whose case folding crosses scripts.
        for x in [0x17F, 0x212A, 0x73, 0x53, 0x6B, 0x4B, 0x1E9E, 0xDF] {
            add(x);
        }
    }
    found.into_iter().take(n)
}

impl Prop {
    fn has(self, c: u32) -> bool {
        let Some(ch) = char::from_u32(c) else {
            return false;
        };
        match self {
            Prop::Any => true,
            Prop::Ascii => ch.is_ascii(),
            Prop::Alphabetic => ch.is_alphabetic(),
            Prop::Letter => ch.is_alphabetic() && !ch.is_numeric(),
            Prop::Upper => ch.is_uppercase() && !ch.is_numeric(),
            Prop::Lower => ch.is_lowercase() && !ch.is_numeric(),
            Prop::Number => ch.is_numeric(),
            Prop::Space => ch.is_whitespace(),
            Prop::Control => ch.is_control(),
        }
    }

    /// `\p{name}` or `\p{name=value}`; only the properties above are known.
    pub(super) fn named(name: &str) -> Option<Self> {
        Some(match name {
            "Any" => Prop::Any,
            "ASCII" => Prop::Ascii,
            "Alphabetic" | "Alpha" => Prop::Alphabetic,
            "L" | "Letter" | "General_Category=L" | "General_Category=Letter" | "gc=L" => {
                Prop::Letter
            }
            "Lu" | "Uppercase_Letter" | "General_Category=Lu" | "gc=Lu" | "Uppercase" | "Upper" => {
                Prop::Upper
            }
            "Ll" | "Lowercase_Letter" | "General_Category=Ll" | "gc=Ll" | "Lowercase" | "Lower" => {
                Prop::Lower
            }
            "N" | "Number" | "General_Category=N" | "gc=N" => Prop::Number,
            "White_Space" | "space" => Prop::Space,
            "Cc" | "Control" | "cntrl" | "General_Category=Cc" | "gc=Cc" => Prop::Control,
            _ => return None,
        })
    }
}

impl Item {
    fn has(&self, c: u32, mode: Mode) -> bool {
        match self {
            Item::Range(lo, hi) => (*lo..=*hi).contains(&c),
            Item::Digit(neg) => (c < 128 && (c as u8).is_ascii_digit()) != *neg,
            Item::Word(neg) => is_word(c, mode) != *neg,
            Item::Space(neg) => is_space(c) != *neg,
            Item::Prop(prop, neg) => prop.has(c) != *neg,
        }
    }
}

impl Class {
    fn contains(&self, c: u32, mode: Mode) -> bool {
        self.items.iter().any(|item| item.has(c, mode))
    }

    /// CharacterSetMatcher: some member of the set canonicalizes like `c`.
    pub(super) fn matches(&self, c: u32, mode: Mode) -> bool {
        let found = match mode.icase && !(c < 128 && !(c as u8).is_ascii_alphabetic()) {
            true => orbit(c, mode).any(|x| self.contains(x, mode)),
            false => self.contains(c, mode),
        };
        found != self.negated
    }
}
