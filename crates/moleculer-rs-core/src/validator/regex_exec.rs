// The matcher of the regex engine: backtracking over the program, on a stack of undo frames.
// Each attempt has a budget of steps that grows with the text, and a limit on the frames it
// may keep, so a pattern that backtracks without end gives up (no match) instead of hanging.

use super::regex::{Inst, One, Regex};
use super::regex_class::{canon, is_line_end, is_word};

const BASE_STEPS: usize = 1_000_000;
const STEPS_PER_UNIT: usize = 32;
const MAX_FRAMES: usize = 4_000_000;
const UNSET: u32 = u32::MAX;

/// One element of the text: a byte of ASCII text, a UTF-16 unit, or a code point with `u`.
trait Unit: Copy {
    fn get(self) -> u32;
}

impl Unit for u8 {
    fn get(self) -> u32 {
        u32::from(self)
    }
}

impl Unit for u16 {
    fn get(self) -> u32 {
        u32::from(self)
    }
}

impl Unit for u32 {
    fn get(self) -> u32 {
        self
    }
}

enum Frame {
    Branch {
        pc: u32,
        pos: u32,
    },
    Cap {
        slot: u32,
        old: u32,
    },
    /// A greedy repeat that can give back units down to `min`: next try one fewer.
    Greedy {
        pc: u32,
        min: u32,
        pos: u32,
        back: bool,
    },
    /// A lazy repeat that can take one more unit at `pos`, the `count`th.
    Lazy {
        pc: u32,
        pos: u32,
        count: u32,
    },
}

struct Exec {
    steps: usize,
    limit: usize,
    /// The budget ran out: no match.
    spent: bool,
}

impl Regex {
    /// `regex.test(text)`.
    pub fn is_match(&self, text: &str) -> bool {
        if text.is_ascii() {
            return self.exec(text.as_bytes());
        }
        match self.mode.unicode {
            true => self.exec(&text.chars().map(u32::from).collect::<Vec<_>>()),
            false => self.exec(&text.encode_utf16().collect::<Vec<_>>()),
        }
    }

    fn exec<T: Unit>(&self, text: &[T]) -> bool {
        let n = text.len();
        if n >= UNSET as usize {
            return false;
        }
        let mut run = Exec {
            steps: 0,
            limit: BASE_STEPS + STEPS_PER_UNIT * n,
            spent: false,
        };
        let mut caps = vec![UNSET; self.slots];
        let last = if self.sticky || self.anchored { 0 } else { n };
        for start in 0..=last {
            caps.fill(UNSET);
            if self
                .run(0, start as u32, text, &mut caps, &mut run)
                .is_some()
            {
                return true;
            }
            if run.spent {
                // the length only: the text is user input
                tracing::warn!(
                    pattern = %self.literal,
                    length = n,
                    "pattern gave up after too much backtracking, the value does not match"
                );
                return false;
            }
        }
        false
    }

    fn word<T: Unit>(&self, text: &[T], i: i64) -> bool {
        usize::try_from(i)
            .ok()
            .and_then(|i| text.get(i))
            .is_some_and(|u| is_word(u.get(), self.mode))
    }

    fn one<T: Unit>(&self, one: &One, unit: T) -> bool {
        let c = unit.get();
        match one {
            One::Char(want) if self.mode.icase => canon(c, self.mode) == *want,
            One::Char(want) => c == *want,
            One::Any => self.dotall || !is_line_end(c),
            One::Set(i) => self.sets[*i].matches(c, self.mode),
        }
    }

    /// The unit `one` would take at `pos` going forward, or before it going back.
    fn take<T: Unit>(&self, one: &One, back: bool, text: &[T], pos: u32) -> bool {
        let at = match back {
            false => text.get(pos as usize),
            true => pos.checked_sub(1).and_then(|p| text.get(p as usize)),
        };
        at.is_some_and(|u| self.one(one, *u))
    }

    /// Runs from `pc` at `from`; `Some(end)` at `Match` or `LookEnd`.
    fn run<T: Unit>(
        &self,
        pc: usize,
        from: u32,
        text: &[T],
        caps: &mut [u32],
        run: &mut Exec,
    ) -> Option<u32> {
        let (mut pc, mut i) = (pc, from);
        let mut stack: Vec<Frame> = Vec::new();
        loop {
            run.steps += 1;
            if run.steps > run.limit || stack.len() > MAX_FRAMES {
                run.spent = true;
                return None;
            }
            let ok: Option<(usize, u32)> = match &self.prog[pc] {
                Inst::Match | Inst::LookEnd => return Some(i),
                Inst::One(one, back) => self
                    .take(one, *back, text, i)
                    .then(|| (pc + 1, if *back { i - 1 } else { i + 1 })),
                Inst::Star {
                    one,
                    back,
                    min,
                    max,
                    greedy,
                } => self.star(
                    pc,
                    (one, *back, *min, *max, *greedy),
                    i,
                    text,
                    &mut stack,
                    run,
                ),
                Inst::Split(a, b) => {
                    stack.push(Frame::Branch {
                        pc: *b as u32,
                        pos: i,
                    });
                    Some((*a, i))
                }
                Inst::Jmp(t) => Some((*t, i)),
                Inst::Save(n) => {
                    stack.push(Frame::Cap {
                        slot: *n as u32,
                        old: caps[*n],
                    });
                    caps[*n] = i;
                    Some((pc + 1, i))
                }
                Inst::Reset(lo, hi) => {
                    for (n, cap) in caps.iter_mut().enumerate().take(*hi + 1).skip(*lo) {
                        if *cap != UNSET {
                            stack.push(Frame::Cap {
                                slot: n as u32,
                                old: *cap,
                            });
                            *cap = UNSET;
                        }
                    }
                    Some((pc + 1, i))
                }
                Inst::Progress(slot) => (caps[*slot] != i).then_some((pc + 1, i)),
                Inst::Bol => {
                    let prev = i.checked_sub(1).map(|p| text[p as usize].get());
                    let hit = prev.is_none() || (self.multiline && prev.is_some_and(is_line_end));
                    hit.then_some((pc + 1, i))
                }
                Inst::Eol => {
                    let cur = text.get(i as usize).map(|u| u.get());
                    let hit = cur.is_none() || (self.multiline && cur.is_some_and(is_line_end));
                    hit.then_some((pc + 1, i))
                }
                Inst::WordB(neg) => {
                    let (before, after) = (
                        self.word(text, i64::from(i) - 1),
                        self.word(text, i64::from(i)),
                    );
                    ((before != after) != *neg).then_some((pc + 1, i))
                }
                Inst::Backref(n, back) => self
                    .backref(*n, *back, text, i, caps, run)
                    .map(|j| (pc + 1, j)),
                Inst::Look { negated, end } => {
                    let mut sub = caps.to_vec();
                    let hit = self.run(pc + 1, i, text, &mut sub, run).is_some();
                    if run.spent {
                        return None;
                    }
                    if hit && !*negated {
                        for (n, v) in sub.iter().enumerate() {
                            if caps[n] != *v {
                                stack.push(Frame::Cap {
                                    slot: n as u32,
                                    old: caps[n],
                                });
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
                        Frame::Cap { slot, old } => caps[slot as usize] = old,
                        Frame::Branch { pc: p, pos } => {
                            (pc, i) = (p as usize, pos);
                            break;
                        }
                        Frame::Greedy {
                            pc: p,
                            min,
                            pos,
                            back,
                        } => {
                            // One unit fewer, then maybe still more to give back.
                            let pos = if back { pos + 1 } else { pos - 1 };
                            if pos != min {
                                stack.push(Frame::Greedy {
                                    pc: p,
                                    min,
                                    pos,
                                    back,
                                });
                            }
                            (pc, i) = (p as usize, pos);
                            break;
                        }
                        Frame::Lazy { pc: p, pos, count } => {
                            let Inst::Star { one, back, max, .. } = &self.prog[p as usize] else {
                                continue;
                            };
                            run.steps += 1;
                            if count < *max && self.take(one, *back, text, pos) {
                                let next = if *back { pos - 1 } else { pos + 1 };
                                stack.push(Frame::Lazy {
                                    pc: p,
                                    pos: next,
                                    count: count + 1,
                                });
                                (pc, i) = (p as usize + 1, next);
                                break;
                            }
                        }
                    }
                },
            }
        }
    }

    /// A repeat of one character matcher: takes the units it must and, greedy, all it can.
    fn star<T: Unit>(
        &self,
        pc: usize,
        rep: (&One, bool, u32, u32, bool),
        from: u32,
        text: &[T],
        stack: &mut Vec<Frame>,
        run: &mut Exec,
    ) -> Option<(usize, u32)> {
        let (one, back, min, max, greedy) = rep;
        let step = |pos: u32| if back { pos - 1 } else { pos + 1 };
        let (mut pos, mut count) = (from, 0u32);
        let want = if greedy { max } else { min };
        while count < want && self.take(one, back, text, pos) {
            pos = step(pos);
            count += 1;
            run.steps += 1;
            if run.steps > run.limit {
                run.spent = true;
                return None;
            }
        }
        if count < min {
            return None;
        }
        match greedy {
            true if count > min => {
                let floor = if back { from - min } else { from + min };
                stack.push(Frame::Greedy {
                    pc: pc as u32 + 1,
                    min: floor,
                    pos,
                    back,
                });
            }
            true => {}
            false => stack.push(Frame::Lazy {
                pc: pc as u32,
                pos,
                count,
            }),
        }
        Some((pc + 1, pos))
    }

    fn backref<T: Unit>(
        &self,
        n: usize,
        back: bool,
        text: &[T],
        i: u32,
        caps: &[u32],
        run: &mut Exec,
    ) -> Option<u32> {
        let (Some(&s), Some(&e)) = (caps.get(2 * n), caps.get(2 * n + 1)) else {
            return Some(i);
        };
        if s == UNSET || e == UNSET || e < s {
            return Some(i);
        }
        let len = (e - s) as usize;
        let at = match back {
            false => i as usize,
            true => (i as usize).checked_sub(len)?,
        };
        let theirs = text.get(at..at + len)?;
        let ours = &text[s as usize..e as usize];
        let fold = |c: u32| {
            if self.mode.icase {
                canon(c, self.mode)
            } else {
                c
            }
        };
        // The units compared are work too: `^(.+)\1$` would be quadratic outside the budget.
        let mut compared = 0;
        let same = ours.iter().zip(theirs).all(|(a, b)| {
            compared += 1;
            fold(a.get()) == fold(b.get())
        });
        run.steps += compared;
        same.then_some(if back { at as u32 } else { (at + len) as u32 })
    }
}
