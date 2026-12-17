// Matcher for the path syntax of path-to-regexp 8: `:name`, `*name` and `{optional}` parts.
// Matching is case-insensitive and accepts one trailing slash, like moleculer-web's routes.

#[derive(Debug, Clone)]
enum Atom {
    Lit(Vec<u8>),
    Param(String),
    Wild(String),
}

#[derive(Debug)]
enum Tok {
    Atom(Atom),
    Group(Vec<Tok>),
}

/// A compiled path; one atom list per combination of optional groups, most complete first.
#[derive(Debug)]
pub(crate) struct Pattern(Vec<Vec<Atom>>);

impl Pattern {
    pub(crate) fn new(path: &str) -> Self {
        let chars: Vec<char> = path.chars().collect();
        let (toks, _) = parse(&chars, 0);
        Self(expand(&toks))
    }

    /// Param values by name when the whole `url` matches.
    pub(crate) fn matches(&self, url: &str) -> Option<Vec<(String, String)>> {
        self.0.iter().find_map(|atoms| {
            let mut found = Vec::new();
            go(atoms, url.as_bytes(), 0, &mut found).then_some(found)
        })
    }
}

fn parse(chars: &[char], mut i: usize) -> (Vec<Tok>, usize) {
    let mut toks = Vec::new();
    let mut lit = String::new();
    let flush = |lit: &mut String, toks: &mut Vec<Tok>| {
        if !lit.is_empty() {
            toks.push(Tok::Atom(Atom::Lit(
                std::mem::take(lit).to_lowercase().into_bytes(),
            )));
        }
    };
    while i < chars.len() {
        match chars[i] {
            '\\' if i + 1 < chars.len() => {
                lit.push(chars[i + 1]);
                i += 2;
            }
            c @ (':' | '*') => {
                let end = (i + 1..chars.len())
                    .find(|&j| !is_ident(chars[j]))
                    .unwrap_or(chars.len());
                if end == i + 1 {
                    lit.push(c);
                    i += 1;
                    continue;
                }
                flush(&mut lit, &mut toks);
                let name: String = chars[i + 1..end].iter().collect();
                toks.push(Tok::Atom(if c == ':' {
                    Atom::Param(name)
                } else {
                    Atom::Wild(name)
                }));
                i = end;
            }
            '{' => {
                flush(&mut lit, &mut toks);
                let (inner, next) = parse(chars, i + 1);
                toks.push(Tok::Group(inner));
                i = next;
            }
            '}' => {
                flush(&mut lit, &mut toks);
                return (toks, i + 1);
            }
            c => {
                lit.push(c);
                i += 1;
            }
        }
    }
    flush(&mut lit, &mut toks);
    (toks, i)
}

fn is_ident(c: char) -> bool {
    c.is_alphanumeric() || c == '_' || c == '$'
}

fn expand(toks: &[Tok]) -> Vec<Vec<Atom>> {
    let mut out = vec![Vec::new()];
    for tok in toks {
        let options: Vec<Vec<Atom>> = match tok {
            Tok::Atom(a) => vec![vec![a.clone()]],
            Tok::Group(inner) => expand(inner).into_iter().chain([Vec::new()]).collect(),
        };
        out = out
            .iter()
            .flat_map(|head| {
                options
                    .iter()
                    .map(move |o| head.iter().chain(o).cloned().collect())
            })
            .collect();
    }
    out
}

fn go(atoms: &[Atom], s: &[u8], pos: usize, found: &mut Vec<(String, String)>) -> bool {
    let Some((atom, rest)) = atoms.split_first() else {
        return s[pos..].is_empty() || &s[pos..] == b"/";
    };
    match atom {
        Atom::Lit(lit) => {
            let end = pos + lit.len();
            s.get(pos..end).is_some_and(|t| t.eq_ignore_ascii_case(lit)) && go(rest, s, end, found)
        }
        Atom::Param(name) | Atom::Wild(name) => {
            let wild = matches!(atom, Atom::Wild(_));
            let limit = if wild {
                s.len()
            } else {
                s[pos..]
                    .iter()
                    .position(|&c| c == b'/')
                    .map_or(s.len(), |p| pos + p)
            };
            (pos + 1..=limit)
                .rev()
                .filter(|&e| std::str::from_utf8(&s[pos..e]).is_ok())
                .any(|e| {
                    let mark = found.len();
                    found.push((
                        name.clone(),
                        String::from_utf8_lossy(&s[pos..e]).into_owned(),
                    ));
                    go(rest, s, e, found) || {
                        found.truncate(mark);
                        false
                    }
                })
        }
    }
}

/// Moleculer's `utils.match`, shared with the broker's event matching.
pub(crate) use moleculer_rs_core::match_pattern as matches;

/// A whitelist or blacklist entry: a moleculer pattern string, or a custom test such as a
/// regular expression.
#[derive(Clone)]
pub enum Mask {
    /// A pattern as `utils.match` reads it.
    Pattern(String),
    /// A test of the action name, e.g. `Mask::test(move |name| re.is_match(name))`.
    Test(std::sync::Arc<dyn Fn(&str) -> bool + Send + Sync>),
}

impl Mask {
    /// A mask from a function, as a `RegExp` mask is.
    pub fn test(f: impl Fn(&str) -> bool + Send + Sync + 'static) -> Self {
        Self::Test(std::sync::Arc::new(f))
    }
}

impl std::fmt::Debug for Mask {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Pattern(p) => write!(f, "{p:?}"),
            Self::Test(_) => f.write_str("<test>"),
        }
    }
}

impl From<&str> for Mask {
    fn from(pattern: &str) -> Self {
        Self::Pattern(pattern.to_owned())
    }
}

impl From<String> for Mask {
    fn from(pattern: String) -> Self {
        Self::Pattern(pattern)
    }
}

/// What a whitelist or blacklist entry can be.
pub(crate) trait Matches {
    fn is_match(&self, action: &str) -> bool;
}

impl Matches for String {
    fn is_match(&self, action: &str) -> bool {
        matches(action, self)
    }
}

impl Matches for Mask {
    fn is_match(&self, action: &str) -> bool {
        match self {
            Self::Pattern(p) => matches(action, p),
            Self::Test(f) => f(action),
        }
    }
}

/// Whether any mask of a whitelist or blacklist matches the action name.
pub(crate) fn any_match<M: Matches>(masks: &[M], action: &str) -> bool {
    masks.iter().any(|mask| mask.is_match(action))
}
