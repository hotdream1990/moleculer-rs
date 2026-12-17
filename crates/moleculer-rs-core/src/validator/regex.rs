// A small backtracking engine for the JS regex syntax `pattern` rules use: classes, groups,
// alternation, greedy and lazy quantifiers, anchors, \b, back references and lookahead.
// Lookbehind and named back references are not supported (the rule is then ignored).

use super::regex_parse::{Class, Item, Node, Parser, fold, is_line_end, is_word};

const MAX_STEPS: usize = 2_000_000;
const MAX_INSTS: usize = 20_000;

enum Inst {
    Char(char),
    Any,
    Class(Class),
    Split(usize, usize),
    Jmp(usize),
    Save(usize),
    Bol,
    Eol,
    WordB(bool),
    Look { negated: bool, end: usize },
    LookEnd,
    Backref(usize),
    Match,
}

enum Frame {
    Branch(usize, usize),
    Cap(usize, usize),
}

pub(super) struct Regex {
    prog: Vec<Inst>,
    ncap: usize,
    icase: bool,
    multiline: bool,
    dotall: bool,
    /// `pattern.toString()`, e.g. `/^a+$/i`.
    pub literal: String,
}

struct Compiler {
    prog: Vec<Inst>,
}

fn split(body: usize, out: usize, greedy: bool) -> Inst {
    if greedy {
        Inst::Split(body, out)
    } else {
        Inst::Split(out, body)
    }
}

impl Compiler {
    fn emit(&mut self, node: &Node) -> Option<()> {
        if self.prog.len() > MAX_INSTS {
            return None;
        }
        match node {
            Node::Empty => {}
            Node::Char(c) => self.prog.push(Inst::Char(*c)),
            Node::Any => self.prog.push(Inst::Any),
            Node::Class(c) => {
                let items = c.items.iter().map(copy_item).collect();
                self.prog.push(Inst::Class(Class {
                    negated: c.negated,
                    items,
                }));
            }
            Node::Bol => self.prog.push(Inst::Bol),
            Node::Eol => self.prog.push(Inst::Eol),
            Node::WordB(neg) => self.prog.push(Inst::WordB(*neg)),
            Node::Backref(n) => self.prog.push(Inst::Backref(*n)),
            Node::Seq(list) => list.iter().try_for_each(|n| self.emit(n))?,
            Node::Group(inner, index) => {
                if let Some(k) = index {
                    self.prog.push(Inst::Save(2 * k));
                }
                self.emit(inner)?;
                if let Some(k) = index {
                    self.prog.push(Inst::Save(2 * k + 1));
                }
            }
            Node::Look(inner, negated) => {
                let at = self.prog.len();
                self.prog.push(Inst::Look {
                    negated: *negated,
                    end: 0,
                });
                self.emit(inner)?;
                self.prog.push(Inst::LookEnd);
                self.prog[at] = Inst::Look {
                    negated: *negated,
                    end: self.prog.len(),
                };
            }
            Node::Alt(list) => {
                let mut jumps = Vec::new();
                for (i, alt) in list.iter().enumerate() {
                    let split = self.prog.len();
                    if i + 1 < list.len() {
                        self.prog.push(Inst::Split(split + 1, 0));
                    }
                    self.emit(alt)?;
                    if i + 1 < list.len() {
                        jumps.push(self.prog.len());
                        self.prog.push(Inst::Jmp(0));
                        self.prog[split] = Inst::Split(split + 1, self.prog.len());
                    }
                }
                let end = self.prog.len();
                for j in jumps {
                    self.prog[j] = Inst::Jmp(end);
                }
            }
            Node::Rep(inner, min, max, greedy) => self.rep(inner, *min, *max, *greedy)?,
        }
        Some(())
    }

    fn rep(&mut self, inner: &Node, min: u32, max: Option<u32>, greedy: bool) -> Option<()> {
        for _ in 0..min {
            self.emit(inner)?;
        }
        match max {
            None => {
                let at = self.prog.len();
                self.prog.push(Inst::Jmp(0));
                self.emit(inner)?;
                self.prog.push(Inst::Jmp(at));
                self.prog[at] = split(at + 1, self.prog.len(), greedy);
            }
            Some(max) => {
                let mut splits = Vec::new();
                for _ in min..max {
                    splits.push(self.prog.len());
                    self.prog.push(Inst::Jmp(0));
                    self.emit(inner)?;
                }
                let end = self.prog.len();
                for at in splits {
                    self.prog[at] = split(at + 1, end, greedy);
                }
            }
        }
        Some(())
    }
}

fn copy_item(item: &Item) -> Item {
    match item {
        Item::Range(a, b) => Item::Range(*a, *b),
        Item::Digit(n) => Item::Digit(*n),
        Item::Word(n) => Item::Word(*n),
        Item::Space(n) => Item::Space(*n),
    }
}

/// `new RegExp(source).toString()`: unescaped `/` is escaped, flags in canonical order.
fn literal(source: &str, flags: &str) -> String {
    let mut out = String::from("/");
    let (mut escaped, mut in_class) = (false, false);
    for c in source.chars() {
        match c {
            '/' if !escaped && !in_class => out.push_str("\\/"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            _ => out.push(c),
        }
        match c {
            '[' if !escaped => in_class = true,
            ']' if !escaped => in_class = false,
            _ => {}
        }
        escaped = c == '\\' && !escaped;
    }
    if source.is_empty() {
        out.push_str("(?:)");
    }
    out.push('/');
    out.extend("dgimsuvy".chars().filter(|f| flags.contains(*f)));
    out
}

impl Regex {
    pub fn new(source: &str, flags: &str) -> Option<Self> {
        let mut parser = Parser {
            chars: source.chars().collect(),
            pos: 0,
            ncap: 0,
        };
        let ast = parser.alt()?;
        if parser.pos != parser.chars.len() {
            return None;
        }
        let mut compiler = Compiler { prog: Vec::new() };
        compiler.emit(&ast)?;
        compiler.prog.push(Inst::Match);
        Some(Self {
            prog: compiler.prog,
            ncap: parser.ncap,
            icase: flags.contains('i'),
            multiline: flags.contains('m'),
            dotall: flags.contains('s'),
            literal: literal(source, flags),
        })
    }

    /// `regex.test(text)`.
    pub fn is_match(&self, text: &str) -> bool {
        let chars: Vec<char> = text.chars().collect();
        let (mut steps, mut caps) = (0, vec![usize::MAX; 2 * (self.ncap + 1)]);
        (0..=chars.len()).any(|start| {
            caps.fill(usize::MAX);
            self.run(0, &chars, start, &mut caps, &mut steps).is_some()
        })
    }

    fn same(&self, a: char, b: char) -> bool {
        a == b || (self.icase && fold(a) == fold(b))
    }

    fn run(
        &self,
        start: usize,
        chars: &[char],
        from: usize,
        caps: &mut [usize],
        steps: &mut usize,
    ) -> Option<usize> {
        let (mut pc, mut i) = (start, from);
        let mut stack: Vec<Frame> = Vec::new();
        loop {
            *steps += 1;
            if *steps > MAX_STEPS {
                return None;
            }
            let at = chars.get(i).copied();
            let ok = match &self.prog[pc] {
                Inst::Match | Inst::LookEnd => return Some(i),
                Inst::Char(c) => at
                    .is_some_and(|a| self.same(a, *c))
                    .then(|| (pc + 1, i + 1)),
                Inst::Any => at
                    .is_some_and(|a| self.dotall || !is_line_end(a))
                    .then(|| (pc + 1, i + 1)),
                Inst::Class(cls) => at
                    .is_some_and(|a| {
                        cls.has(a)
                            || (self.icase
                                && (cls.has(fold(a)) || a.to_uppercase().any(|u| cls.has(u))))
                    })
                    .then(|| (pc + 1, i + 1)),
                Inst::Split(a, b) => {
                    stack.push(Frame::Branch(*b, i));
                    Some((*a, i))
                }
                Inst::Jmp(t) => Some((*t, i)),
                Inst::Save(n) => {
                    stack.push(Frame::Cap(*n, caps[*n]));
                    caps[*n] = i;
                    Some((pc + 1, i))
                }
                Inst::Bol => {
                    let hit = i == 0 || (self.multiline && is_line_end(chars[i - 1]));
                    hit.then_some((pc + 1, i))
                }
                Inst::Eol => {
                    let hit = at.is_none() || (self.multiline && at.is_some_and(is_line_end));
                    hit.then_some((pc + 1, i))
                }
                Inst::WordB(neg) => {
                    let before = i > 0 && is_word(chars[i - 1]);
                    let after = at.is_some_and(is_word);
                    ((before != after) != *neg).then_some((pc + 1, i))
                }
                Inst::Backref(n) => self.backref(*n, chars, i, caps).map(|j| (pc + 1, j)),
                Inst::Look { negated, end } => {
                    let mut sub = caps.to_owned();
                    let hit = self.run(pc + 1, chars, i, &mut sub, steps).is_some();
                    if hit && !*negated {
                        for (n, v) in sub.iter().enumerate() {
                            if caps[n] != *v {
                                stack.push(Frame::Cap(n, caps[n]));
                                caps[n] = *v;
                            }
                        }
                    }
                    (hit != *negated).then_some((*end, i))
                }
            };
            match ok {
                Some((p, j)) => (pc, i) = (p, j),
                None => loop {
                    match stack.pop()? {
                        Frame::Cap(n, old) => caps[n] = old,
                        Frame::Branch(p, j) => {
                            (pc, i) = (p, j);
                            break;
                        }
                    }
                },
            }
        }
    }

    fn backref(&self, n: usize, chars: &[char], i: usize, caps: &[usize]) -> Option<usize> {
        let (Some(&s), Some(&e)) = (caps.get(2 * n), caps.get(2 * n + 1)) else {
            return Some(i);
        };
        if s == usize::MAX || e == usize::MAX || e < s {
            return Some(i);
        }
        let len = e - s;
        let same =
            i + len <= chars.len() && (0..len).all(|k| self.same(chars[s + k], chars[i + k]));
        same.then_some(i + len)
    }
}
