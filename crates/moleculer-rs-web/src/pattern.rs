// Matcher for the path syntax of path-to-regexp 8: `:name`, `*name` and `{optional}` parts.
// By default matching is case-insensitive and accepts one trailing slash, like moleculer-web's
// routes; `PathToRegexpOptions` changes either.
// Paths that path-to-regexp rejects are rejected with its error text.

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

/// How the paths of a route's aliases match: moleculer-web's `pathToRegexpOptions`, with the
/// names and defaults of path-to-regexp 8.
///
/// ```
/// use moleculer_rs_web::{PathToRegexpOptions, RouteConfig};
///
/// // `/api/V1/Health` no longer reaches the alias `GET v1/health`.
/// let route = RouteConfig::new("/api")
///     .alias("GET v1/health", "health.check")
///     .path_to_regexp_options(PathToRegexpOptions {
///         sensitive: true,
///         ..Default::default()
///     });
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PathToRegexpOptions {
    /// Letter case counts. Default: false.
    pub sensitive: bool,
    /// A path also matches with a `/` after it. Default: true. As in moleculer-web, one trailing
    /// slash of a request URL is removed before matching whatever this says, so `false` only
    /// refuses a second one.
    pub trailing: bool,
}

impl Default for PathToRegexpOptions {
    fn default() -> Self {
        Self {
            sensitive: false,
            trailing: true,
        }
    }
}

/// A compiled path; one atom list per combination of optional groups, most complete first.
#[derive(Debug)]
pub(crate) struct Pattern {
    combos: Vec<Vec<Atom>>,
    options: PathToRegexpOptions,
}

/// path-to-regexp stops at 256 combinations of optional groups.
const MAX_COMBINATIONS: usize = 256;

/// Groups inside groups: path-to-regexp has no limit, but the lexer recurses once per level and
/// a route path can come from a peer (`api.addRoute`), so 10,000 `{` would overflow the stack.
const MAX_GROUP_DEPTH: usize = 32;

impl Pattern {
    /// Compiles `path`; the error is path-to-regexp's message for a path it does not accept.
    pub(crate) fn new(path: &str, options: PathToRegexpOptions) -> Result<Self, String> {
        let mut lexer = Lexer {
            chars: path.chars().collect(),
            at: 0,
            sensitive: options.sensitive,
        };
        let build = |lexer: &mut Lexer| -> Result<Vec<Vec<Atom>>, String> {
            let toks = lexer.consume(0)?;
            let combos = expand(&toks)?;
            combos.iter().try_for_each(|atoms| check_text(atoms))?;
            Ok(combos)
        };
        build(&mut lexer)
            .map(|combos| Self { combos, options })
            .map_err(|msg| {
                format!("{msg}: {path}; visit https://git.new/pathToRegexpError for info")
            })
    }

    /// Param values by name when the whole `url` matches.
    pub(crate) fn matches(&self, url: &str) -> Option<Vec<(String, String)>> {
        self.combos.iter().find_map(|atoms| {
            let mut found = Vec::new();
            go(atoms, url, 0, &mut found, self.options).then(|| {
                found
                    .into_iter()
                    .map(|(name, from, to)| (name.to_owned(), url[from..to].to_owned()))
                    .collect()
            })
        })
    }
}

struct Lexer {
    chars: Vec<char>,
    at: usize,
    sensitive: bool,
}

impl Lexer {
    /// The tokens up to the `}` that closes a group, or to the end of the path; `depth` is how
    /// many groups are open.
    fn consume(&mut self, depth: usize) -> Result<Vec<Tok>, String> {
        let in_group = depth > 0;
        let mut toks = Vec::new();
        let mut lit = String::new();
        let sensitive = self.sensitive;
        let flush = |lit: &mut String, toks: &mut Vec<Tok>| {
            if !lit.is_empty() {
                let text = std::mem::take(lit);
                let text = if sensitive { text } else { text.to_lowercase() };
                toks.push(Tok::Atom(Atom::Lit(text.into_bytes())));
            }
        };
        while let Some(&c) = self.chars.get(self.at) {
            self.at += 1;
            match c {
                '}' if in_group => {
                    flush(&mut lit, &mut toks);
                    return Ok(toks);
                }
                '\\' => {
                    let Some(&next) = self.chars.get(self.at) else {
                        return Err(format!("Unexpected end after \\ at index {}", self.at));
                    };
                    lit.push(next);
                    self.at += 1;
                }
                ':' | '*' => {
                    let name = self.name()?;
                    flush(&mut lit, &mut toks);
                    toks.push(Tok::Atom(match c {
                        ':' => Atom::Param(name),
                        _ => Atom::Wild(name),
                    }));
                }
                '{' => {
                    if depth >= MAX_GROUP_DEPTH {
                        return Err(format!("Too many nested groups at index {}", self.at - 1));
                    }
                    flush(&mut lit, &mut toks);
                    toks.push(Tok::Group(self.consume(depth + 1)?));
                }
                '}' | '(' | ')' | '[' | ']' | '+' | '?' | '!' => {
                    return Err(format!("Unexpected {c} at index {}", self.at - 1));
                }
                c => lit.push(c),
            }
        }
        if in_group {
            return Err(format!("Unexpected end at index {}, expected }}", self.at));
        }
        flush(&mut lit, &mut toks);
        Ok(toks)
    }

    /// The name after `:` or `*`: an identifier or a quoted string.
    fn name(&mut self) -> Result<String, String> {
        let mut name = String::new();
        match self.chars.get(self.at) {
            Some(&c) if id_start(c) => {
                while let Some(&c) = self.chars.get(self.at).filter(|&&c| id_continue(c)) {
                    name.push(c);
                    self.at += 1;
                }
            }
            Some('"') => {
                let quote = self.at;
                let mut closed = false;
                while self.at < self.chars.len() {
                    self.at += 1;
                    if self.chars.get(self.at) == Some(&'"') {
                        self.at += 1;
                        closed = true;
                        break;
                    }
                    if self.chars.get(self.at) == Some(&'\\') {
                        self.at += 1;
                    }
                    name.extend(self.chars.get(self.at));
                }
                if !closed {
                    return Err(format!("Unterminated quote at index {quote}"));
                }
            }
            _ => {}
        }
        match name.is_empty() {
            true => Err(format!("Missing parameter name at index {}", self.at)),
            false => Ok(name),
        }
    }
}

/// `ID_Start` of path-to-regexp, as far as `char` tells.
fn id_start(c: char) -> bool {
    c == '$' || c == '_' || c.is_alphabetic()
}

fn id_continue(c: char) -> bool {
    id_start(c) || c.is_numeric() || c == '\u{200c}' || c == '\u{200d}'
}

fn expand(toks: &[Tok]) -> Result<Vec<Vec<Atom>>, String> {
    let mut out = vec![Vec::new()];
    for tok in toks {
        let options: Vec<Vec<Atom>> = match tok {
            Tok::Atom(a) => vec![vec![a.clone()]],
            Tok::Group(inner) => expand(inner)?.into_iter().chain([Vec::new()]).collect(),
        };
        out = out
            .iter()
            .flat_map(|head| {
                options
                    .iter()
                    .map(move |o| head.iter().chain(o).cloned().collect())
            })
            .collect();
        if out.len() > MAX_COMBINATIONS {
            return Err("Too many path combinations".into());
        }
    }
    Ok(out)
}

/// A param or wildcard needs text between it and the capture before it.
fn check_text(atoms: &[Atom]) -> Result<(), String> {
    let (mut captured, mut text) = (false, false);
    for atom in atoms {
        let (name, kind) = match atom {
            Atom::Lit(_) => {
                text = true;
                continue;
            }
            Atom::Param(n) => (n, "param"),
            Atom::Wild(n) => (n, "wildcard"),
        };
        if captured && !text {
            return Err(format!("Missing text before \"{name}\" {kind}"));
        }
        (captured, text) = (true, false);
    }
    Ok(())
}

/// Matches `atoms` from `pos`; `found` collects the byte range of each param.
fn go<'a>(
    atoms: &'a [Atom],
    url: &str,
    pos: usize,
    found: &mut Vec<(&'a str, usize, usize)>,
    options: PathToRegexpOptions,
) -> bool {
    let s = url.as_bytes();
    let Some((atom, rest)) = atoms.split_first() else {
        return s[pos..].is_empty() || options.trailing && &s[pos..] == b"/";
    };
    match atom {
        Atom::Lit(lit) => {
            let end = pos + lit.len();
            s.get(pos..end).is_some_and(|t| match options.sensitive {
                true => t == lit,
                false => t.eq_ignore_ascii_case(lit),
            }) && go(rest, url, end, found, options)
        }
        Atom::Param(name) | Atom::Wild(name) => {
            let limit = match atom {
                Atom::Wild(_) => s.len(),
                _ => s[pos..]
                    .iter()
                    .position(|&c| c == b'/')
                    .map_or(s.len(), |p| pos + p),
            };
            // Only char boundaries give valid text; checking the boundary keeps this linear.
            (pos + 1..=limit)
                .rev()
                .filter(|&e| url.is_char_boundary(e))
                .any(|e| {
                    let mark = found.len();
                    found.push((name, pos, e));
                    go(rest, url, e, found, options) || {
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
#[non_exhaustive]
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
