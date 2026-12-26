// Character sets of the JS regex engine: classes, \d \w \s, case folding and \p{..}.

use unicode_properties::{GeneralCategory, UnicodeGeneralCategory};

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

/// A `\p{..}` property: a set of General_Category values, or one of a few binary properties
/// from the character classes of Rust's standard library.
#[derive(Clone, Copy)]
pub(super) enum Prop {
    Any,
    Ascii,
    Assigned,
    Alphabetic,
    Uppercase,
    Lowercase,
    Space,
    /// One bit for each `GeneralCategory` in the set.
    Category(u32),
}

/// The General_Category values named by `name`, as bits.
fn categories(name: &str) -> Option<u32> {
    use GeneralCategory::*;
    let list: &[GeneralCategory] = match name {
        "L" | "Letter" => &[
            UppercaseLetter,
            LowercaseLetter,
            TitlecaseLetter,
            ModifierLetter,
            OtherLetter,
        ],
        "LC" | "Cased_Letter" => &[UppercaseLetter, LowercaseLetter, TitlecaseLetter],
        "Lu" | "Uppercase_Letter" => &[UppercaseLetter],
        "Ll" | "Lowercase_Letter" => &[LowercaseLetter],
        "Lt" | "Titlecase_Letter" => &[TitlecaseLetter],
        "Lm" | "Modifier_Letter" => &[ModifierLetter],
        "Lo" | "Other_Letter" => &[OtherLetter],
        "M" | "Mark" | "Combining_Mark" => &[NonspacingMark, SpacingMark, EnclosingMark],
        "Mn" | "Nonspacing_Mark" => &[NonspacingMark],
        "Mc" | "Spacing_Mark" => &[SpacingMark],
        "Me" | "Enclosing_Mark" => &[EnclosingMark],
        "N" | "Number" => &[DecimalNumber, LetterNumber, OtherNumber],
        "Nd" | "Decimal_Number" | "digit" => &[DecimalNumber],
        "Nl" | "Letter_Number" => &[LetterNumber],
        "No" | "Other_Number" => &[OtherNumber],
        "P" | "Punctuation" | "punct" => &[
            ConnectorPunctuation,
            DashPunctuation,
            OpenPunctuation,
            ClosePunctuation,
            InitialPunctuation,
            FinalPunctuation,
            OtherPunctuation,
        ],
        "Pc" | "Connector_Punctuation" => &[ConnectorPunctuation],
        "Pd" | "Dash_Punctuation" => &[DashPunctuation],
        "Ps" | "Open_Punctuation" => &[OpenPunctuation],
        "Pe" | "Close_Punctuation" => &[ClosePunctuation],
        "Pi" | "Initial_Punctuation" => &[InitialPunctuation],
        "Pf" | "Final_Punctuation" => &[FinalPunctuation],
        "Po" | "Other_Punctuation" => &[OtherPunctuation],
        "S" | "Symbol" => &[MathSymbol, CurrencySymbol, ModifierSymbol, OtherSymbol],
        "Sm" | "Math_Symbol" => &[MathSymbol],
        "Sc" | "Currency_Symbol" => &[CurrencySymbol],
        "Sk" | "Modifier_Symbol" => &[ModifierSymbol],
        "So" | "Other_Symbol" => &[OtherSymbol],
        "Z" | "Separator" => &[SpaceSeparator, LineSeparator, ParagraphSeparator],
        "Zs" | "Space_Separator" => &[SpaceSeparator],
        "Zl" | "Line_Separator" => &[LineSeparator],
        "Zp" | "Paragraph_Separator" => &[ParagraphSeparator],
        "C" | "Other" => &[Control, Format, Surrogate, PrivateUse, Unassigned],
        "Cc" | "Control" | "cntrl" => &[Control],
        "Cf" | "Format" => &[Format],
        "Cs" | "Surrogate" => &[Surrogate],
        "Co" | "Private_Use" => &[PrivateUse],
        "Cn" | "Unassigned" => &[Unassigned],
        _ => return None,
    };
    Some(list.iter().fold(0, |bits, c| bits | 1 << *c as u32))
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
            Prop::Assigned => ch.general_category() != GeneralCategory::Unassigned,
            Prop::Alphabetic => ch.is_alphabetic(),
            Prop::Uppercase => ch.is_uppercase(),
            Prop::Lowercase => ch.is_lowercase(),
            Prop::Space => ch.is_whitespace(),
            Prop::Category(set) => set & 1 << ch.general_category() as u32 != 0,
        }
    }

    /// `\p{name}` or `\p{General_Category=value}`; only the properties above are known.
    pub(super) fn named(name: &str) -> Option<Self> {
        let value = name.strip_prefix("General_Category=");
        if let Some(value) = value.or_else(|| name.strip_prefix("gc=")) {
            return categories(value).map(Prop::Category);
        }
        Some(match name {
            "Any" => Prop::Any,
            "ASCII" => Prop::Ascii,
            "Assigned" => Prop::Assigned,
            "Alphabetic" | "Alpha" => Prop::Alphabetic,
            "Uppercase" | "Upper" => Prop::Uppercase,
            "Lowercase" | "Lower" => Prop::Lowercase,
            "White_Space" | "space" => Prop::Space,
            _ => Prop::Category(categories(name)?),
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
