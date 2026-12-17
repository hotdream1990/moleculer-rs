// Parser of the JS regex syntax into a small syntax tree.

use super::js;

pub(super) enum Item {
    Range(char, char),
    Digit(bool),
    Word(bool),
    Space(bool),
}

pub(super) struct Class {
    pub(super) negated: bool,
    pub(super) items: Vec<Item>,
}

pub(super) enum Node {
    Empty,
    Char(char),
    Any,
    Class(Class),
    Bol,
    Eol,
    WordB(bool),
    Group(Box<Node>, Option<usize>),
    Look(Box<Node>, bool),
    Backref(usize),
    Seq(Vec<Node>),
    Alt(Vec<Node>),
    Rep(Box<Node>, u32, Option<u32>, bool),
}

pub(super) struct Parser {
    pub(super) chars: Vec<char>,
    pub(super) pos: usize,
    pub(super) ncap: usize,
}

type Parsed<T> = Option<T>;

impl Parser {
    fn peek(&self) -> Option<char> {
        self.chars.get(self.pos).copied()
    }

    fn eat(&mut self, c: char) -> bool {
        let hit = self.peek() == Some(c);
        self.pos += usize::from(hit);
        hit
    }

    pub(super) fn alt(&mut self) -> Parsed<Node> {
        let mut list = vec![self.seq()?];
        while self.eat('|') {
            list.push(self.seq()?);
        }
        Some(if list.len() == 1 {
            list.remove(0)
        } else {
            Node::Alt(list)
        })
    }

    fn seq(&mut self) -> Parsed<Node> {
        let mut list = Vec::new();
        while let Some(c) = self.peek() {
            if c == '|' || c == ')' {
                break;
            }
            let atom = self.atom()?;
            list.push(self.quantified(atom)?);
        }
        Some(match list.len() {
            0 => Node::Empty,
            1 => list.remove(0),
            _ => Node::Seq(list),
        })
    }

    fn number(&mut self) -> Option<u32> {
        let start = self.pos;
        while self.peek().is_some_and(|c| c.is_ascii_digit()) {
            self.pos += 1;
        }
        let digits: String = self.chars[start..self.pos].iter().collect();
        digits.parse().ok()
    }

    fn braces(&mut self) -> Option<(u32, Option<u32>)> {
        let save = self.pos;
        self.pos += 1;
        let min = self.number();
        let out = match (min, self.eat(',')) {
            (Some(n), false) => Some((n, Some(n))),
            (Some(n), true) => Some((n, self.number())),
            _ => None,
        };
        if out.is_some() && self.eat('}') {
            return out;
        }
        self.pos = save;
        None
    }

    fn quantified(&mut self, atom: Node) -> Parsed<Node> {
        let (min, max) = match self.peek() {
            Some('*') => (0, None),
            Some('+') => (1, None),
            Some('?') => (0, Some(1)),
            Some('{') => match self.braces() {
                Some(range) => {
                    let greedy = !self.eat('?');
                    return Some(Node::Rep(Box::new(atom), range.0, range.1, greedy));
                }
                None => return Some(atom),
            },
            _ => return Some(atom),
        };
        self.pos += 1;
        let greedy = !self.eat('?');
        Some(Node::Rep(Box::new(atom), min, max, greedy))
    }

    fn atom(&mut self) -> Parsed<Node> {
        let c = self.peek()?;
        self.pos += 1;
        Some(match c {
            '(' => return self.group(),
            '[' => Node::Class(self.class()?),
            '.' => Node::Any,
            '^' => Node::Bol,
            '$' => Node::Eol,
            '\\' => self.escape()?,
            '*' | '+' | '?' => return None,
            c => Node::Char(c),
        })
    }

    fn group(&mut self) -> Parsed<Node> {
        let mut capture = true;
        let mut look = None;
        if self.eat('?') {
            capture = false;
            match self.peek()? {
                ':' => self.pos += 1,
                '=' | '!' => {
                    look = Some(self.peek()? == '!');
                    self.pos += 1;
                }
                '<' if !matches!(self.chars.get(self.pos + 1), Some('=' | '!')) => {
                    while self.peek()? != '>' {
                        self.pos += 1;
                    }
                    self.pos += 1;
                    capture = true;
                }
                _ => return None,
            }
        }
        let index = capture.then(|| {
            self.ncap += 1;
            self.ncap
        });
        let inner = self.alt()?;
        if !self.eat(')') {
            return None;
        }
        Some(match look {
            Some(negated) => Node::Look(Box::new(inner), negated),
            None => Node::Group(Box::new(inner), index),
        })
    }

    fn hex(&mut self, n: usize) -> Option<char> {
        let digits: String = self.chars.get(self.pos..self.pos + n)?.iter().collect();
        self.pos += n;
        char::from_u32(u32::from_str_radix(&digits, 16).ok()?)
    }

    /// An escape after `\`: a class shorthand or one character.
    fn escape_item(&mut self, in_class: bool) -> Option<Result<char, Item>> {
        let c = self.peek()?;
        self.pos += 1;
        Some(Ok(match c {
            'd' => return Some(Err(Item::Digit(false))),
            'D' => return Some(Err(Item::Digit(true))),
            'w' => return Some(Err(Item::Word(false))),
            'W' => return Some(Err(Item::Word(true))),
            's' => return Some(Err(Item::Space(false))),
            'S' => return Some(Err(Item::Space(true))),
            'n' => '\n',
            'r' => '\r',
            't' => '\t',
            'v' => '\u{b}',
            'f' => '\u{c}',
            '0' => '\0',
            'b' if in_class => '\u{8}',
            'x' => self.hex(2)?,
            'u' if self.eat('{') => {
                let end = self.chars[self.pos..].iter().position(|&c| c == '}')?;
                let digits: String = self.chars[self.pos..self.pos + end].iter().collect();
                self.pos += end + 1;
                char::from_u32(u32::from_str_radix(&digits, 16).ok()?)?
            }
            'u' => self.hex(4)?,
            'c' => char::from_u32(u32::from(self.peek()?) % 32).inspect(|_| self.pos += 1)?,
            c => c,
        }))
    }

    fn escape(&mut self) -> Parsed<Node> {
        match self.peek()? {
            'b' | 'B' => {
                let negated = self.peek() == Some('B');
                self.pos += 1;
                Some(Node::WordB(negated))
            }
            c @ '1'..='9' => {
                self.pos += 1;
                Some(Node::Backref(c as usize - '0' as usize))
            }
            'k' => None,
            _ => Some(match self.escape_item(false)? {
                Ok(c) => Node::Char(c),
                Err(item) => Node::Class(Class {
                    negated: false,
                    items: vec![item],
                }),
            }),
        }
    }

    fn class(&mut self) -> Parsed<Class> {
        let negated = self.eat('^');
        let mut items = Vec::new();
        while !self.eat(']') {
            let lo = self.class_atom()?;
            let range = self.peek() == Some('-') && self.chars.get(self.pos + 1) != Some(&']');
            match (lo, range) {
                (Ok(lo), true) => {
                    self.pos += 1;
                    match self.class_atom()? {
                        Ok(hi) if hi >= lo => items.push(Item::Range(lo, hi)),
                        _ => return None,
                    }
                }
                (Ok(c), false) => items.push(Item::Range(c, c)),
                (Err(item), _) => items.push(item),
            }
        }
        Some(Class { negated, items })
    }

    fn class_atom(&mut self) -> Parsed<Result<char, Item>> {
        let c = self.peek()?;
        self.pos += 1;
        if c == '\\' {
            self.escape_item(true)
        } else {
            Some(Ok(c))
        }
    }
}

pub(super) fn is_word(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '_'
}

pub(super) fn is_line_end(c: char) -> bool {
    matches!(c, '\n' | '\r' | '\u{2028}' | '\u{2029}')
}

pub(super) fn fold(c: char) -> char {
    c.to_lowercase().next().unwrap_or(c)
}

impl Class {
    pub(super) fn has(&self, c: char) -> bool {
        let hit = self.items.iter().any(|item| match item {
            Item::Range(lo, hi) => (*lo..=*hi).contains(&c),
            Item::Digit(neg) => c.is_ascii_digit() != *neg,
            Item::Word(neg) => is_word(c) != *neg,
            Item::Space(neg) => (js::is_js_space(c) || is_line_end(c)) != *neg,
        });
        hit != self.negated
    }
}
