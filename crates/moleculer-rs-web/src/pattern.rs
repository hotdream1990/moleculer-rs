// Matcher for the path syntax of path-to-regexp 8: `:name`, `*name` and `{optional}` parts.
// By default matching is case-insensitive and accepts one trailing slash, like moleculer-web's
// routes; `PathToRegexpOptions` changes either.
// Paths that path-to-regexp rejects are rejected with its error text.

#[derive(Debug, Clone)]
enum Atom {
    Lit(Vec<u8>),
    Capture(Capture),
}

/// A `:name` or `*name`, and what it may take; see `constrain`.
#[derive(Debug, Clone, Default)]
struct Capture {
    name: String,
    wild: bool,
    /// It takes no `/`.
    segment: bool,
    /// It stops where this text starts; empty: nowhere.
    stop: Vec<u8>,
    or: Or,
}

/// What a capture can also be when nothing it may take up to `stop` leads to a match.
#[derive(Debug, Clone, Default)]
enum Or {
    #[default]
    Nothing,
    /// Exactly this text.
    Text(Vec<u8>),
    /// Anything without a `/`.
    Segment,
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
            let mut combos = combos;
            for atoms in &mut combos {
                check_text(atoms)?;
                constrain(atoms);
            }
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
                    toks.push(Tok::Atom(Atom::Capture(Capture {
                        name,
                        wild: c == '*',
                        ..Capture::default()
                    })));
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
        let Atom::Capture(capture) = atom else {
            text = true;
            continue;
        };
        if captured && !text {
            let kind = if capture.wild { "wildcard" } else { "param" };
            return Err(format!("Missing text before \"{}\" {kind}", capture.name));
        }
        (captured, text) = (true, false);
    }
    Ok(())
}

/// Limits each capture as path-to-regexp 8 does (`toRegExpSource`). A capture that follows
/// another one is kept from running over the text between them, so matching a URL takes time in
/// proportion to its length, not to a power of it.
fn constrain(atoms: &mut [Atom]) {
    // The text since the last capture, and the text right after the last wildcard.
    let (mut before, mut after_wild) = (Vec::new(), Vec::new());
    // What the current segment has had, and whether the last capture was a wildcard.
    let (mut params, mut wilds, mut last_wild) = (false, false, false);
    for i in 0..atoms.len() {
        let (head, later) = atoms.split_at_mut(i + 1);
        let capture = match &mut head[i] {
            Atom::Lit(text) => {
                before.extend_from_slice(text);
                if last_wild {
                    after_wild.extend_from_slice(text);
                }
                if text.contains(&b'/') {
                    (params, wilds) = (false, false);
                }
                continue;
            }
            Atom::Capture(capture) => capture,
        };
        if capture.wild {
            if wilds {
                capture.stop = before.clone();
            } else if !after_wild.is_empty() {
                capture.stop = after_wild.clone();
                capture.or = Or::Segment;
            }
            after_wild.clear();
            wilds = true;
        } else {
            capture.segment = true;
            if wilds {
                capture.stop = before.clone();
            } else if wildcard_in_segment(later) {
                capture.stop = leading_text(later);
            } else if params {
                capture.stop = before.clone();
                capture.or = Or::Text(before.clone());
            }
            params = true;
        }
        last_wild = capture.wild;
        before.clear();
    }
}

fn wildcard_in_segment(atoms: &[Atom]) -> bool {
    for atom in atoms {
        match atom {
            Atom::Capture(c) if c.wild => return true,
            Atom::Lit(text) if text.contains(&b'/') => break,
            _ => {}
        }
    }
    false
}

fn leading_text(atoms: &[Atom]) -> Vec<u8> {
    atoms
        .iter()
        .map_while(|atom| match atom {
            Atom::Lit(text) => Some(text.as_slice()),
            Atom::Capture(_) => None,
        })
        .flatten()
        .copied()
        .collect()
}

fn starts_with(s: &[u8], text: &[u8], sensitive: bool) -> bool {
    s.get(..text.len()).is_some_and(|t| match sensitive {
        true => t == text,
        false => t.eq_ignore_ascii_case(text),
    })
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
    let capture = match atom {
        Atom::Lit(lit) => {
            return starts_with(&s[pos..], lit, options.sensitive)
                && go(rest, url, pos + lit.len(), found, options);
        }
        Atom::Capture(capture) => capture,
    };
    let segment_end = || {
        s[pos..]
            .iter()
            .position(|&c| c == b'/')
            .map_or(s.len(), |p| pos + p)
    };
    // One scan up to whichever ends the capture first: looking for the `/` alone would read the
    // whole segment again from every position.
    let limit = match capture.stop.is_empty() {
        true if !capture.segment => s.len(),
        true => segment_end(),
        false => (pos..s.len())
            .find(|&i| {
                capture.segment && s[i] == b'/'
                    || starts_with(&s[i..], &capture.stop, options.sensitive)
            })
            .unwrap_or(s.len()),
    };
    // Only ends past `limit`: the others have been tried by then.
    let other = match &capture.or {
        Or::Nothing => None,
        Or::Text(text) => {
            let end = pos + text.len();
            (end > limit && starts_with(&s[pos..], text, options.sensitive)).then_some(end..=end)
        }
        Or::Segment => Some(limit + 1..=segment_end()),
    };
    (pos + 1..=limit)
        .rev()
        .chain(other.into_iter().flat_map(Iterator::rev))
        .filter(|&e| url.is_char_boundary(e))
        .any(|e| {
            let mark = found.len();
            found.push((&capture.name, pos, e));
            go(rest, url, e, found, options) || {
                found.truncate(mark);
                false
            }
        })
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
