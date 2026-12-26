// A backtracking engine for the JS regex syntax that `pattern` rules and a few built-in rules
// use: what `RegExp.prototype.test` answers for the flags `dgimsuvy`, with UTF-16 units
// (code points with `u`), case folding, classes, groups, named and numbered back references,
// lookahead and lookbehind, greedy and lazy quantifiers. A match attempt stops after a budget
// of steps (see `regex_exec.rs`), so a pattern like `^(a+)+$` cannot hold a thread for long.
// `\p{..}` knows the General_Category values and a few binary properties, no scripts; the `v`
// flag has no set notation.

use super::regex_class::{Class, Mode, canon};
use super::regex_parse::{Node, nullable, parse};

const MAX_INSTS: usize = 100_000;

pub(super) enum One {
    /// A character, folded when the `i` flag is on.
    Char(u32),
    Any,
    Set(usize),
}

pub(super) enum Inst {
    One(One, bool),
    /// `min` to `max` repeats of a single character matcher, the greedy ones undoable.
    Star {
        one: One,
        back: bool,
        min: u32,
        max: u32,
        greedy: bool,
    },
    Split(usize, usize),
    Jmp(usize),
    Save(usize),
    /// Capture slots `lo..=hi` start a loop iteration unset.
    Reset(usize, usize),
    /// Fails an iteration that has not moved since the slot was saved.
    Progress(usize),
    Bol,
    Eol,
    WordB(bool),
    Look {
        negated: bool,
        end: usize,
    },
    LookEnd,
    Backref(usize, bool),
    Match,
}

pub(super) struct Regex {
    pub(super) prog: Vec<Inst>,
    pub(super) sets: Vec<Class>,
    pub(super) slots: usize,
    pub(super) mode: Mode,
    pub(super) multiline: bool,
    pub(super) dotall: bool,
    pub(super) sticky: bool,
    /// The program starts with `^` and no `m` flag: only the start of the text can match.
    pub(super) anchored: bool,
    /// `pattern.toString()`, e.g. `/^a+$/i`.
    pub literal: String,
}

struct Compiler {
    prog: Vec<Inst>,
    sets: Vec<Class>,
    mode: Mode,
    next_slot: usize,
}

type Res = Result<(), String>;

fn too_large() -> String {
    "Regular expression too large".into()
}

impl Compiler {
    fn push(&mut self, inst: Inst) -> Res {
        if self.prog.len() >= MAX_INSTS {
            return Err(too_large());
        }
        self.prog.push(inst);
        Ok(())
    }

    fn one(&mut self, node: &Node) -> Option<One> {
        Some(match node {
            Node::Char(c) if self.mode.icase => One::Char(canon(*c, self.mode)),
            Node::Char(c) => One::Char(*c),
            Node::Any => One::Any,
            Node::Set(class) => {
                self.sets.push(class.clone());
                One::Set(self.sets.len() - 1)
            }
            _ => return None,
        })
    }

    fn emit(&mut self, node: &Node, back: bool) -> Res {
        match node {
            Node::Empty => {}
            Node::Char(_) | Node::Any | Node::Set(_) => {
                let one = self.one(node).ok_or_else(too_large)?;
                self.push(Inst::One(one, back))?;
            }
            Node::Bol => self.push(Inst::Bol)?,
            Node::Eol => self.push(Inst::Eol)?,
            Node::WordB(neg) => self.push(Inst::WordB(*neg))?,
            Node::Backref(n) => self.push(Inst::Backref(*n, back))?,
            Node::Seq(list) => match back {
                false => list.iter().try_for_each(|n| self.emit(n, back))?,
                true => list.iter().rev().try_for_each(|n| self.emit(n, back))?,
            },
            Node::Group(inner, index) => {
                // Matching backwards meets the end of the group first.
                let (open, close) = index.map_or((0, 0), |k| match back {
                    false => (2 * k, 2 * k + 1),
                    true => (2 * k + 1, 2 * k),
                });
                if index.is_some() {
                    self.push(Inst::Save(open))?;
                }
                self.emit(inner, back)?;
                if index.is_some() {
                    self.push(Inst::Save(close))?;
                }
            }
            Node::Look {
                body,
                ahead,
                negated,
            } => {
                let at = self.prog.len();
                self.push(Inst::Look {
                    negated: *negated,
                    end: 0,
                })?;
                self.emit(body, !*ahead)?;
                self.push(Inst::LookEnd)?;
                self.prog[at] = Inst::Look {
                    negated: *negated,
                    end: self.prog.len(),
                };
            }
            Node::Alt(list) => {
                let mut jumps = Vec::new();
                for (i, alt) in list.iter().enumerate() {
                    let split = self.prog.len();
                    let last = i + 1 == list.len();
                    if !last {
                        self.push(Inst::Split(split + 1, 0))?;
                    }
                    self.emit(alt, back)?;
                    if !last {
                        jumps.push(self.prog.len());
                        self.push(Inst::Jmp(0))?;
                        self.prog[split] = Inst::Split(split + 1, self.prog.len());
                    }
                }
                let end = self.prog.len();
                for j in jumps {
                    self.prog[j] = Inst::Jmp(end);
                }
            }
            Node::Rep {
                node,
                min,
                max,
                greedy,
                groups,
            } => self.rep(node, (*min, *max, *greedy), *groups, back)?,
        }
        Ok(())
    }

    fn rep(
        &mut self,
        inner: &Node,
        count: (u32, Option<u32>, bool),
        groups: (usize, usize),
        back: bool,
    ) -> Res {
        let (min, max, greedy) = count;
        if let Some(one) = self.one(inner) {
            let max = max.unwrap_or(u32::MAX);
            return self.push(Inst::Star {
                one,
                back,
                min,
                max,
                greedy,
            });
        }
        // One iteration: its capture groups unset first, and a check that it moved when it
        // may match nothing, which only the iterations past `min` need.
        let slot = self.next_slot;
        self.next_slot += 1;
        let iteration = |me: &mut Self, check: bool| -> Res {
            if groups.0 <= groups.1 {
                me.push(Inst::Reset(2 * groups.0, 2 * groups.1 + 1))?;
            }
            let progress = check && nullable(inner);
            if progress {
                me.push(Inst::Save(slot))?;
            }
            me.emit(inner, back)?;
            if progress {
                me.push(Inst::Progress(slot))?;
            }
            Ok(())
        };
        for _ in 0..min {
            let before = self.prog.len();
            iteration(self, false)?;
            // An iteration that emits nothing, as `(?:)` does, leaves every other one empty too.
            if self.prog.len() == before {
                break;
            }
        }
        let split = |first: usize, out: usize| match greedy {
            true => Inst::Split(first, out),
            false => Inst::Split(out, first),
        };
        match max {
            None => {
                let at = self.prog.len();
                self.push(Inst::Jmp(0))?;
                iteration(self, true)?;
                self.push(Inst::Jmp(at))?;
                self.prog[at] = split(at + 1, self.prog.len());
            }
            Some(max) => {
                let mut splits = Vec::new();
                for _ in min..max {
                    splits.push(self.prog.len());
                    self.push(Inst::Jmp(0))?;
                    iteration(self, true)?;
                }
                let end = self.prog.len();
                for at in splits {
                    self.prog[at] = split(at + 1, end);
                }
            }
        }
        Ok(())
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
            '\u{2028}' => out.push_str("\\u2028"),
            '\u{2029}' => out.push_str("\\u2029"),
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

/// `new RegExp(source, flags)`: the flags must be known, once each, and not both `u` and `v`.
fn check_flags(flags: &str) -> Res {
    let mut seen = String::new();
    for f in flags.chars() {
        if !"dgimsuvy".contains(f) || seen.contains(f) {
            return Err(format!(
                "Invalid flags supplied to RegExp constructor '{flags}'"
            ));
        }
        seen.push(f);
    }
    match seen.contains('u') && seen.contains('v') {
        true => Err(format!(
            "Invalid flags supplied to RegExp constructor '{flags}'"
        )),
        false => Ok(()),
    }
}

/// Whether the program starts with `^`, after any lookarounds: they only look, so the start
/// of the text still decides, as in the `currency` rule's `(?=.*\d)^`.
fn starts_at_bol(prog: &[Inst]) -> bool {
    let mut pc = 0;
    while let Some(Inst::Look { end, .. }) = prog.get(pc) {
        pc = *end;
    }
    matches!(prog.get(pc), Some(Inst::Bol))
}

impl Regex {
    pub fn new(source: &str, flags: &str) -> Result<Self, String> {
        check_flags(flags)?;
        let has = |f: char| flags.contains(f);
        let mode = Mode {
            icase: has('i'),
            unicode: has('u') || has('v'),
        };
        let invalid = |why: String| format!("Invalid regular expression: /{source}/{flags}: {why}");
        let parsed = parse(source, mode.unicode, has('v')).map_err(invalid)?;
        let slots = 2 * (parsed.groups + 1);
        let mut compiler = Compiler {
            prog: Vec::new(),
            sets: Vec::new(),
            mode,
            next_slot: slots,
        };
        compiler.emit(&parsed.node, false).map_err(invalid)?;
        compiler.push(Inst::Match).map_err(invalid)?;
        let multiline = has('m');
        Ok(Self {
            anchored: !multiline && starts_at_bol(&compiler.prog),
            prog: compiler.prog,
            sets: compiler.sets,
            slots: compiler.next_slot,
            mode,
            multiline,
            dotall: has('s'),
            sticky: has('y'),
            literal: literal(source, flags),
        })
    }
}
