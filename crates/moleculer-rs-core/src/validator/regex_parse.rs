// Parser of the JS regex syntax (ES2024 with the Annex B forms of web pages) into a tree.
// `unicode` is the `u` or `v` flag: strict syntax and code points instead of UTF-16 units.

use super::regex_class::Class;

pub(super) enum Node {
    Empty,
    Char(u32),
    Any,
    Set(Class),
    Bol,
    Eol,
    /// `\b`, or `\B` when negated.
    WordB(bool),
    Group(Box<Node>, Option<usize>),
    Look {
        body: Box<Node>,
        ahead: bool,
        negated: bool,
    },
    Backref(usize),
    Seq(Vec<Node>),
    Alt(Vec<Node>),
    Rep {
        node: Box<Node>,
        min: u32,
        max: Option<u32>,
        greedy: bool,
        /// The capture groups inside, which every iteration starts without.
        groups: (usize, usize),
    },
}

const MAX_DEPTH: usize = 200;

pub(super) struct Parsed {
    pub(super) node: Node,
    pub(super) groups: usize,
}

pub(super) struct Parser {
    pub(super) chars: Vec<u32>,
    pub(super) pos: usize,
    pub(super) unicode: bool,
    pub(super) ncap: usize,
    pub(super) total: usize,
    pub(super) names: Vec<(String, usize)>,
    pub(super) depth: usize,
    pub(super) sets: bool,
}

pub(super) type Res<T> = Result<T, String>;

/// The pattern as the engine reads it: UTF-16 units, or code points with `u`.
pub(super) fn units(source: &str, unicode: bool) -> Vec<u32> {
    match unicode {
        true => source.chars().map(u32::from).collect(),
        false => source.encode_utf16().map(u32::from).collect(),
    }
}

/// `sets` is the `v` flag, whose set notation (nested classes, `&&`, `--`) is not read.
pub(super) fn parse(source: &str, unicode: bool, sets: bool) -> Res<Parsed> {
    let chars = units(source, unicode);
    let (total, names) = prescan(&chars)?;
    let mut parser = Parser {
        chars,
        pos: 0,
        unicode,
        ncap: 0,
        total,
        names,
        depth: 0,
        sets,
    };
    let node = parser.alt()?;
    match parser.peek() {
        None => Ok(Parsed {
            node,
            groups: parser.ncap.max(total),
        }),
        Some(_) => Err("Unmatched ')'".into()),
    }
}

pub(super) fn is(c: Option<u32>, ch: char) -> bool {
    c == Some(ch as u32)
}

/// The number of capture groups and the names of the named ones, which `\1` and `\k<n>` need
/// to know before the groups are parsed.
fn prescan(chars: &[u32]) -> Res<(usize, Vec<(String, usize)>)> {
    let (mut count, mut names, mut i, mut in_class) = (0, Vec::new(), 0, false);
    while i < chars.len() {
        match char::from_u32(chars[i]) {
            Some('\\') => i += 1,
            Some('[') => in_class = true,
            Some(']') => in_class = false,
            Some('(') if !in_class => {
                let (next, after) = (chars.get(i + 1).copied(), chars.get(i + 2).copied());
                if !is(next, '?') {
                    count += 1;
                } else if is(after, '<') && !matches!(chars.get(i + 3), Some(0x3D | 0x21)) {
                    count += 1;
                    let (name, _) = read_name(chars, i + 3)?;
                    if names.iter().any(|(n, _)| *n == name) {
                        return Err("Duplicate capture group name".into());
                    }
                    names.push((name, count));
                }
            }
            _ => {}
        }
        i += 1;
    }
    Ok((count, names))
}

/// An identifier up to `>`, and the position after it.
pub(super) fn read_name(chars: &[u32], from: usize) -> Res<(String, usize)> {
    let bad = || "Invalid capture group name".to_string();
    let end = chars[from..]
        .iter()
        .position(|c| *c == '>' as u32)
        .ok_or_else(bad)?;
    let name: String = chars[from..from + end]
        .iter()
        .map(|c| char::from_u32(*c).ok_or_else(bad))
        .collect::<Res<_>>()?;
    let mut it = name.chars();
    let start = |c: char| c == '$' || c == '_' || c.is_alphabetic();
    let part = |c: char| start(c) || c.is_alphanumeric() || c == '\u{200c}' || c == '\u{200d}';
    match it.next() {
        Some(c) if start(c) && it.all(part) => Ok((name, from + end + 1)),
        _ => Err(bad()),
    }
}

impl Parser {
    pub(super) fn peek(&self) -> Option<u32> {
        self.chars.get(self.pos).copied()
    }

    pub(super) fn peek_is(&self, ch: char) -> bool {
        is(self.peek(), ch)
    }

    pub(super) fn at(&self, offset: usize) -> Option<u32> {
        self.chars.get(self.pos + offset).copied()
    }

    pub(super) fn eat(&mut self, ch: char) -> bool {
        let hit = self.peek_is(ch);
        self.pos += usize::from(hit);
        hit
    }

    fn alt(&mut self) -> Res<Node> {
        let mut list = vec![self.seq()?];
        while self.eat('|') {
            list.push(self.seq()?);
        }
        Ok(match list.len() {
            1 => list.remove(0),
            _ => Node::Alt(list),
        })
    }

    fn seq(&mut self) -> Res<Node> {
        let mut list = Vec::new();
        while let Some(c) = self.peek() {
            if c == '|' as u32 || c == ')' as u32 {
                break;
            }
            list.push(self.term()?);
        }
        Ok(match list.len() {
            0 => Node::Empty,
            1 => list.remove(0),
            _ => Node::Seq(list),
        })
    }

    pub(super) fn number(&mut self) -> Option<u32> {
        let start = self.pos;
        let mut n: u64 = 0;
        while let Some(d) = self
            .peek()
            .and_then(char::from_u32)
            .and_then(|c| c.to_digit(10))
        {
            n = (n * 10 + u64::from(d)).min(u64::from(u32::MAX));
            self.pos += 1;
        }
        (self.pos > start).then_some(n as u32)
    }

    /// `{n}`, `{n,}` or `{n,m}` at the position; `None` and nothing eaten when it is not one.
    fn braces(&mut self) -> Res<Option<(u32, Option<u32>)>> {
        let save = self.pos;
        self.pos += 1;
        let range = match self.number() {
            Some(n) if self.eat(',') => Some((n, self.number())),
            Some(n) => Some((n, Some(n))),
            None => None,
        };
        if range.is_some() && self.eat('}') {
            if let Some((min, Some(max))) = range
                && min > max
            {
                return Err("numbers out of order in {} quantifier".into());
            }
            return Ok(range);
        }
        self.pos = save;
        Ok(None)
    }

    /// An atom with its quantifier.
    fn term(&mut self) -> Res<Node> {
        let before = self.ncap;
        let c = self.peek().and_then(char::from_u32);
        let atom = match c {
            Some('^') => return self.assertion(Node::Bol),
            Some('$') => return self.assertion(Node::Eol),
            Some('*' | '+' | '?') => return Err("Nothing to repeat".into()),
            Some('{') => {
                if self.unicode || self.braces()?.is_some() {
                    return Err("Nothing to repeat".into());
                }
                self.pos += 1;
                Node::Char('{' as u32)
            }
            Some('}' | ']') if self.unicode => return Err("Lone quantifier brackets".into()),
            Some('\\') if matches!(self.at(1).and_then(char::from_u32), Some('b' | 'B')) => {
                let negated = self.at(1) == Some('B' as u32);
                self.pos += 2;
                return self.assertion(Node::WordB(negated));
            }
            Some('(') => {
                self.pos += 1;
                let group = self.group()?;
                // A lookahead takes a quantifier on web pages, but not with `u`.
                let Node::Look { ahead, .. } = &group else {
                    return self.quantified(group, before);
                };
                match *ahead && !self.unicode {
                    true => group,
                    false => return self.assertion(group),
                }
            }
            Some('.') => {
                self.pos += 1;
                Node::Any
            }
            Some('[') => {
                self.pos += 1;
                Node::Set(self.class()?)
            }
            Some('\\') => {
                self.pos += 1;
                self.atom_escape()?
            }
            _ => {
                let c = self.peek().ok_or("Unexpected end")?;
                self.pos += 1;
                Node::Char(c)
            }
        };
        self.quantified(atom, before)
    }

    /// An assertion cannot be repeated.
    fn assertion(&mut self, node: Node) -> Res<Node> {
        self.pos += usize::from(matches!(node, Node::Bol | Node::Eol));
        let quantifier = match self.peek().and_then(char::from_u32) {
            Some('*' | '+' | '?') => true,
            Some('{') => self.braces()?.is_some() || self.unicode,
            _ => false,
        };
        match quantifier {
            true => Err("Nothing to repeat".into()),
            false => Ok(node),
        }
    }

    fn quantified(&mut self, atom: Node, before: usize) -> Res<Node> {
        let (min, max) = match self.peek().and_then(char::from_u32) {
            Some('*') => (0, None),
            Some('+') => (1, None),
            Some('?') => (0, Some(1)),
            Some('{') => match self.braces()? {
                Some(range) => return Ok(self.finish_rep(atom, range.0, range.1, before)),
                None if self.unicode => return Err("Incomplete quantifier".into()),
                None => return Ok(atom),
            },
            _ => return Ok(atom),
        };
        self.pos += 1;
        Ok(self.finish_rep(atom, min, max, before))
    }

    fn finish_rep(&mut self, atom: Node, min: u32, max: Option<u32>, before: usize) -> Node {
        let greedy = !self.eat('?');
        Node::Rep {
            node: Box::new(atom),
            min,
            max,
            greedy,
            groups: (before + 1, self.ncap),
        }
    }

    /// After `(`.
    fn group(&mut self) -> Res<Node> {
        self.depth += 1;
        if self.depth > MAX_DEPTH {
            return Err("Regular expression too large".into());
        }
        let mut capture = true;
        let mut look = None;
        if self.eat('?') {
            capture = false;
            let next = self.peek().and_then(char::from_u32);
            match next {
                Some(':') => self.pos += 1,
                Some('=' | '!') => {
                    look = Some((true, next == Some('!')));
                    self.pos += 1;
                }
                Some('<') if matches!(self.at(1), Some(0x3D | 0x21)) => {
                    look = Some((false, self.at(1) == Some('!' as u32)));
                    self.pos += 2;
                }
                Some('<') => {
                    let (_, after) = read_name(&self.chars, self.pos + 1)?;
                    self.pos = after;
                    capture = true;
                }
                _ => return Err("Invalid group".into()),
            }
        }
        let index = capture.then(|| {
            self.ncap += 1;
            self.ncap
        });
        let inner = self.alt()?;
        if !self.eat(')') {
            return Err("Unterminated group".into());
        }
        self.depth -= 1;
        Ok(match look {
            Some((ahead, negated)) => Node::Look {
                body: Box::new(inner),
                ahead,
                negated,
            },
            None => Node::Group(Box::new(inner), index),
        })
    }
}

/// Whether the node can match the empty string, so that a loop over it needs a progress check.
pub(super) fn nullable(node: &Node) -> bool {
    match node {
        Node::Char(_) | Node::Any | Node::Set(_) => false,
        Node::Group(inner, _) => nullable(inner),
        Node::Seq(list) => list.iter().all(nullable),
        Node::Alt(list) => list.iter().any(nullable),
        Node::Rep { node, min, .. } => *min == 0 || nullable(node),
        _ => true,
    }
}
