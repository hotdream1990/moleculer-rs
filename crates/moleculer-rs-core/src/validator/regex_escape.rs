// Escapes and character classes of the regex parser.

use super::regex_class::{Class, Item, Prop};
use super::regex_parse::{Node, Parser, Res, read_name};

/// One character, or a class escape.
pub(super) enum Esc {
    Char(u32),
    Item(Item),
}

impl Esc {
    pub(super) fn into_item(self) -> Item {
        match self {
            Esc::Char(c) => Item::Range(c, c),
            Esc::Item(item) => item,
        }
    }
}

impl Parser {
    pub(super) fn hex(&mut self, n: usize) -> Option<u32> {
        let digits = self.chars.get(self.pos..self.pos + n)?;
        let mut code = 0;
        for d in digits {
            code = code * 16 + char::from_u32(*d)?.to_digit(16)?;
        }
        self.pos += n;
        Some(code)
    }

    /// `\u` escapes after the `u`: four digits, a pair of them with `u`, or `{..}` with `u`.
    pub(super) fn unicode_escape(&mut self) -> Option<u32> {
        let save = self.pos;
        if self.unicode && self.eat('{') {
            let end = self.chars[self.pos..]
                .iter()
                .position(|c| *c == '}' as u32)?;
            let digits = &self.chars[self.pos..self.pos + end];
            let text: String = digits.iter().filter_map(|c| char::from_u32(*c)).collect();
            let code = u32::from_str_radix(&text, 16)
                .ok()
                .filter(|c| *c <= 0x10FFFF && !text.is_empty());
            self.pos += end + 1;
            return code.or_else(|| {
                self.pos = save;
                None
            });
        }
        let high = self.hex(4)?;
        if self.unicode
            && (0xD800..0xDC00).contains(&high)
            && self.peek_is('\\')
            && self.at(1) == Some('u' as u32)
        {
            let after = self.pos;
            self.pos += 2;
            match self.hex(4) {
                Some(low) if (0xDC00..0xE000).contains(&low) => {
                    return Some(0x10000 + ((high - 0xD800) << 10) + (low - 0xDC00));
                }
                _ => self.pos = after,
            }
        }
        Some(high)
    }

    /// The legacy octal escape starting at the digit just read.
    pub(super) fn octal(&mut self, first: u32) -> u32 {
        let mut code = first;
        let more = if first <= 3 { 2 } else { 1 };
        for _ in 0..more {
            match self
                .peek()
                .and_then(char::from_u32)
                .and_then(|c| c.to_digit(8))
            {
                Some(d) => {
                    code = code * 8 + d;
                    self.pos += 1;
                }
                None => break,
            }
        }
        code
    }

    /// An escape that is one character, or a class: after the `\`, outside classes.
    pub(super) fn atom_escape(&mut self) -> Res<Node> {
        let c = self.peek().ok_or("\\ at end of pattern")?;
        let ch = char::from_u32(c).unwrap_or('\u{FFFD}');
        if ch.is_ascii_digit() && ch != '0' {
            let start = self.pos;
            let n = self.number().unwrap_or(u32::MAX) as usize;
            if n <= self.total {
                return Ok(Node::Backref(n));
            }
            if self.unicode {
                return Err("Invalid escape".into());
            }
            self.pos = start + 1;
            return Ok(Node::Char(match ch {
                '8' | '9' => c,
                _ => self.octal(ch.to_digit(8).unwrap_or(0)),
            }));
        }
        if ch == 'k' && (self.unicode || !self.names.is_empty()) {
            self.pos += 1;
            if !self.eat('<') {
                return Err("Invalid named reference".into());
            }
            let (name, after) = read_name(&self.chars, self.pos)
                .map_err(|_| "Invalid named reference".to_string())?;
            self.pos = after;
            let at = self.names.iter().find(|(n, _)| *n == name);
            return at
                .map(|(_, i)| Node::Backref(*i))
                .ok_or_else(|| "Invalid named reference".into());
        }
        Ok(match self.escape(false)? {
            Esc::Char(c) => Node::Char(c),
            Esc::Item(item) => Node::Set(Class {
                negated: false,
                items: vec![item],
            }),
        })
    }

    /// A character escape or a class escape (`\d`, `\p{L}`), after the `\`.
    pub(super) fn escape(&mut self, in_class: bool) -> Res<Esc> {
        let c = self.peek().ok_or("\\ at end of pattern")?;
        self.pos += 1;
        let ch = char::from_u32(c).unwrap_or('\u{FFFD}');
        Ok(Esc::Char(match ch {
            'd' => return Ok(Esc::Item(Item::Digit(false))),
            'D' => return Ok(Esc::Item(Item::Digit(true))),
            'w' => return Ok(Esc::Item(Item::Word(false))),
            'W' => return Ok(Esc::Item(Item::Word(true))),
            's' => return Ok(Esc::Item(Item::Space(false))),
            'S' => return Ok(Esc::Item(Item::Space(true))),
            'p' | 'P' if self.unicode => return self.property(ch == 'P').map(Esc::Item),
            'n' => 0x0A,
            'r' => 0x0D,
            't' => 0x09,
            'v' => 0x0B,
            'f' => 0x0C,
            'b' if in_class => 0x08,
            '-' if in_class && self.unicode => c,
            '0' if !self
                .peek()
                .and_then(char::from_u32)
                .is_some_and(|d| d.is_ascii_digit()) =>
            {
                0
            }
            '0'..='7' if !self.unicode => self.octal(ch.to_digit(8).unwrap_or(0)),
            '8' | '9' if !self.unicode => c,
            'c' => return self.control(in_class),
            'x' => match self.hex(2) {
                Some(code) => code,
                None if self.unicode => return Err("Invalid escape".into()),
                None => c,
            },
            'u' => match self.unicode_escape() {
                Some(code) => code,
                None if self.unicode => return Err("Invalid Unicode escape".into()),
                None => c,
            },
            'k' if !self.unicode && !self.names.is_empty() => {
                return Err("Invalid named reference".into());
            }
            _ if self.unicode => match "^$\\.*+?()[]{}|/".contains(ch) {
                true => c,
                false => return Err("Invalid escape".into()),
            },
            _ => c,
        }))
    }

    /// `\cX`: a control character; without a letter it is a backslash and the `c` after it.
    pub(super) fn control(&mut self, in_class: bool) -> Res<Esc> {
        let next = self.peek().and_then(char::from_u32);
        let letter = next.is_some_and(|l| l.is_ascii_alphabetic());
        let class_extra =
            in_class && !self.unicode && next.is_some_and(|l| l.is_ascii_digit() || l == '_');
        if letter || class_extra {
            self.pos += 1;
            return Ok(Esc::Char(next.map_or(0, |l| l as u32 % 32)));
        }
        match self.unicode {
            true => Err("Invalid unicode escape".into()),
            false => {
                self.pos -= 1;
                Ok(Esc::Char('\\' as u32))
            }
        }
    }

    /// `{name}` or `{name=value}` after `\p` or `\P`.
    pub(super) fn property(&mut self, negated: bool) -> Res<Item> {
        let bad = || "Invalid property name".to_string();
        if !self.eat('{') {
            return Err(bad());
        }
        let end = self.chars[self.pos..]
            .iter()
            .position(|c| *c == '}' as u32)
            .ok_or_else(bad)?;
        let name: String = self.chars[self.pos..self.pos + end]
            .iter()
            .filter_map(|c| char::from_u32(*c))
            .collect();
        self.pos += end + 1;
        let prop = Prop::named(&name).ok_or_else(|| {
            format!(
                "Invalid property name: \\p{{{name}}} is not supported, only the General_Category \
                 values and Any, ASCII, Assigned, Alphabetic, Uppercase, Lowercase and \
                 White_Space; write other sets, such as a script, as code point ranges"
            )
        })?;
        Ok(Item::Prop(prop, negated))
    }

    /// After `[`.
    pub(super) fn class(&mut self) -> Res<Class> {
        let negated = self.eat('^');
        let mut items = Vec::new();
        while !self.eat(']') {
            if self.sets {
                self.check_set_syntax()?;
            }
            let low = self.class_atom()?;
            let range = self.peek_is('-') && self.at(1).is_some() && self.at(1) != Some(']' as u32);
            if !range {
                items.push(low.into_item());
                continue;
            }
            self.pos += 1;
            let high = self.class_atom()?;
            match (low, high) {
                (Esc::Char(lo), Esc::Char(hi)) if lo > hi => {
                    return Err("Range out of order in character class".into());
                }
                (Esc::Char(lo), Esc::Char(hi)) => items.push(Item::Range(lo, hi)),
                _ if self.unicode => return Err("Invalid character class".into()),
                (low, high) => {
                    items.extend([low.into_item(), Item::Range(0x2D, 0x2D), high.into_item()]);
                }
            }
        }
        Ok(Class { negated, items })
    }

    /// The `v` flag reads sets: its set operators and nested classes are not supported, and
    /// these characters must be escaped in a class.
    fn check_set_syntax(&self) -> Res<()> {
        let c = self.peek().and_then(char::from_u32);
        let double = self.at(1) == self.peek();
        match c {
            Some('[') => Err("Set notation of the 'v' flag is not supported".into()),
            Some('&' | '-') if double => {
                Err("Set notation of the 'v' flag is not supported".into())
            }
            Some('(' | ')' | '{' | '}' | '/' | '-' | '|') => {
                Err("Invalid character in character class".into())
            }
            Some(c) if double && "!#$%*+,.:;<=>?@^`~".contains(c) => {
                Err("Invalid set operation in character class".into())
            }
            _ => Ok(()),
        }
    }

    pub(super) fn class_atom(&mut self) -> Res<Esc> {
        let c = self.peek().ok_or("Unterminated character class")?;
        self.pos += 1;
        match char::from_u32(c) {
            Some('\\') => self.escape(true),
            _ => Ok(Esc::Char(c)),
        }
    }
}
