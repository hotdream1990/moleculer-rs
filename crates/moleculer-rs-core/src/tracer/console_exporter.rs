// Ported from moleculerjs/moleculer src/tracing/exporters/console.js

use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::{Arc, Mutex},
};

use serde_json::Value;

use super::{Exporter, SpanData};

/// Most spans kept while their trace is unfinished; past it the oldest are dropped. Ids and parent
/// ids come from other nodes, so a trace may never end.
const MAX_WAITING: usize = 10_000;

const GREY: (&str, &str) = ("\x1b[90m", "\x1b[39m");
const BOLD: (&str, &str) = ("\x1b[1m", "\x1b[22m");
const RED: (&str, &str) = ("\x1b[31m", "\x1b[39m");
const YELLOW: (&str, &str) = ("\x1b[33m", "\x1b[39m");
const CYAN: (&str, &str) = ("\x1b[36m", "\x1b[39m");

/// Prints each finished trace as a tree with a timeline gauge. Colors are off by default;
/// turn them on with [`colors`](Self::colors).
pub struct ConsoleExporter {
    width: usize,
    gauge_width: usize,
    colors: bool,
    logger: Arc<dyn Fn(&str) + Send + Sync>,
    spans: Mutex<Waiting>,
}

struct Item {
    span: SpanData,
    children: Vec<Arc<str>>,
}

/// The spans of unfinished traces, and the order they came in.
#[derive(Default)]
struct Waiting {
    items: HashMap<Arc<str>, Item>,
    order: VecDeque<Arc<str>>,
}

impl Waiting {
    fn add(&mut self, span: &SpanData) {
        let item = Item {
            span: slim(span),
            children: Vec::new(),
        };
        let replaced = self.items.insert(span.id.clone(), item).is_some();
        if !replaced {
            self.order.push_back(span.id.clone());
            self.trim();
        }
        if let Some(parent) = parent_of(span).and_then(|p| self.items.get_mut(p))
            && (!replaced || !parent.children.contains(&span.id))
        {
            parent.children.push(span.id.clone());
        }
    }

    /// Drops the oldest spans past the limit, and the ids of spans that are gone.
    fn trim(&mut self) {
        while self.items.len() > MAX_WAITING {
            let Some(old) = self.order.pop_front() else {
                break;
            };
            self.items.remove(&old);
        }
        if self.order.len() > 2 * MAX_WAITING {
            let items = &self.items;
            self.order.retain(|id| items.contains_key(id));
        }
    }

    /// Forgets `id` and everything under it.
    fn remove(&mut self, id: &str) {
        let gone: Vec<Arc<str>> = tree(&self.items, id)
            .into_iter()
            .map(|(item, ..)| item.span.id.clone())
            .collect();
        for id in gone {
            self.items.remove(&id);
        }
    }
}

/// What the tree needs of a span: the name, times, error flag and the two tags it shows.
fn slim(span: &SpanData) -> SpanData {
    let mut span = span.clone();
    span.tags
        .retain(|k, _| k == "fromCache" || k == "remoteCall");
    span.logs.clear();
    if span.error.is_some() {
        span.error = Some(Value::Bool(true));
    }
    span
}

impl Default for ConsoleExporter {
    fn default() -> Self {
        Self {
            width: 100,
            gauge_width: 40,
            colors: false,
            logger: Arc::new(|line| println!("{line}")),
            spans: Mutex::default(),
        }
    }
}

impl ConsoleExporter {
    /// Sends each output line to `logger` instead of stdout.
    pub fn logger(mut self, logger: impl Fn(&str) + Send + Sync + 'static) -> Self {
        self.logger = Arc::new(logger);
        self
    }

    /// Sets the table width. Default: 100.
    pub fn width(mut self, width: usize) -> Self {
        self.width = width.max(60);
        self
    }

    /// Uses ANSI colors, as Moleculer's `colors` option.
    pub fn colors(mut self, colors: bool) -> Self {
        self.colors = colors;
        self
    }

    /// Sets the width of the timeline gauge. Default: 40.
    pub fn gauge_width(mut self, gauge_width: usize) -> Self {
        self.gauge_width = gauge_width.max(1);
        self
    }

    /// Wraps `text` in the escape codes, which also hold inside nested ones; plain without colors.
    fn paint(&self, codes: &[(&str, &str)], text: &str) -> String {
        if !self.colors {
            return text.to_owned();
        }
        let (mut open, mut close, mut text) = (String::new(), String::new(), text.to_owned());
        for (on, off) in codes.iter().filter(|(on, _)| !on.is_empty()) {
            open.push_str(on);
            close.push_str(off);
            text = text.replace(off, &format!("{off}{on}"));
        }
        format!("{open}{text}{close}")
    }

    fn print(&self, spans: &HashMap<Arc<str>, Item>, id: &str) {
        let nodes = tree(spans, id);
        let Some(&(main, ..)) = nodes.first() else {
            return;
        };
        let depth = nodes.iter().map(|n| n.1).max().unwrap_or(1);
        let total = nodes.len();
        let inner = self.width.saturating_sub(4);
        let line = |text: &str| {
            let (open, close) = (self.paint(&[GREY], "│ "), self.paint(&[GREY], " │"));
            (self.logger)(&format!("{open}{text}{close}"))
        };
        let rule = |l: &str, r: &str| {
            let rule = format!("{l}{}{r}", "─".repeat(self.width.saturating_sub(2)));
            (self.logger)(&self.paint(&[GREY], &rule))
        };
        let tail_len = format!(" Depth: {depth} Total: {total}").len();
        let id_text = fit(id, inner.saturating_sub(tail_len + "ID: ".len()));
        rule("┌", "┐");
        line(&format!(
            "{}{} {}{} {}{}",
            self.paint(&[GREY], "ID: "),
            self.paint(&[BOLD], &id_text),
            self.paint(&[GREY], "Depth: "),
            self.paint(&[BOLD], &depth.to_string()),
            self.paint(&[GREY], "Total: "),
            self.paint(&[BOLD], &total.to_string()),
        ));
        rule("├", "┤");
        // The guide of each ancestor below the root: blank after a last child, a bar otherwise.
        let mut guides: Vec<&str> = Vec::new();
        for (item, level, last) in nodes {
            guides.truncate(level.saturating_sub(2));
            self.print_span(main, item, &guides.concat(), last, &line);
            if let Some(last) = last {
                guides.push(if last { "  " } else { "│ " });
            }
        }
        rule("└", "┘");
    }

    /// `last` is `None` for the root span.
    fn print_span(
        &self,
        main: &Item,
        item: &Item,
        prefix: &str,
        last: Option<bool>,
        line: &dyn Fn(&str),
    ) {
        let (span, gw) = (&item.span, self.gauge_width);
        let time = span.duration.map_or("?".into(), humanize);
        let indent = match last {
            None => String::new(),
            Some(last) => format!(
                "{prefix}{}{} ",
                if last { "└─" } else { "├─" },
                if item.children.is_empty() {
                    "──"
                } else {
                    "┬─"
                }
            ),
        };
        let mut caption = span.name.clone();
        if span.tags.get("fromCache").is_some_and(|v| v == true) {
            caption += " *";
        }
        if span.tags.get("remoteCall").is_some_and(|v| v == true) {
            caption += " »";
        }
        if span.error.is_some() {
            caption += " ×";
        }
        let space = self
            .width
            .saturating_sub(4 + gw + 3 + time.chars().count() + 1);
        let space = space.saturating_sub(indent.chars().count());
        let gauge = self.gauge(&main.span, span, gw);
        let row = format!(
            "{}{} {time} {gauge}",
            self.paint(&[GREY], &indent),
            fit(&caption, space)
        );
        line(&self.paint(&[BOLD, color(span)], &row));
    }
}

impl Exporter for ConsoleExporter {
    fn span_started(&self, span: &SpanData) {
        let mut waiting = self.spans.lock().unwrap_or_else(|e| e.into_inner());
        waiting.add(span);
    }

    fn span_finished(&self, span: &SpanData) {
        let mut waiting = self.spans.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(item) = waiting.items.get_mut(&span.id) {
            item.span = slim(span);
        }
        if !parent_of(span).is_some_and(|p| waiting.items.contains_key(p)) {
            self.print(&waiting.items, &span.id);
            waiting.remove(&span.id);
        }
    }

    fn stop(&self) {
        let mut waiting = self.spans.lock().unwrap_or_else(|e| e.into_inner());
        waiting.items.clear();
        waiting.order.clear();
    }
}

/// The parent of a span; a span that names itself has none, or its tree would never end.
fn parent_of(span: &SpanData) -> Option<&Arc<str>> {
    span.parent_id.as_ref().filter(|p| **p != span.id)
}

/// The span `root` and those under it in print order, each once, with its level (starting at 1
/// for the root) and, except for the root, whether it is the last of its siblings. Walks with a
/// stack and skips a span it has seen: ids and parent ids come from other nodes, so the chain
/// can be long, and a span can be listed under two parents.
fn tree<'a>(
    spans: &'a HashMap<Arc<str>, Item>,
    root: &str,
) -> Vec<(&'a Item, usize, Option<bool>)> {
    let mut out = Vec::new();
    let mut seen: HashSet<&str> = HashSet::new();
    let mut stack = Vec::new();
    if let Some((id, item)) = spans.get_key_value(root) {
        seen.insert(id);
        stack.push((item, 1, None));
    }
    while let Some((item, level, last)) = stack.pop() {
        out.push((item, level, last));
        let kids: Vec<&Item> = item
            .children
            .iter()
            .filter_map(|c| spans.get_key_value(c))
            .filter(|(id, _)| seen.insert(id))
            .map(|(_, child)| child)
            .collect();
        let count = kids.len();
        for (i, kid) in kids.into_iter().enumerate().rev() {
            stack.push((kid, level + 1, Some(i + 1 == count)));
        }
    }
    out
}

/// Pads `s` to `space` characters, or cuts it and ends with dots.
fn fit(s: &str, space: usize) -> String {
    let len = s.chars().count();
    if len <= space {
        return format!("{s}{}", " ".repeat(space - len));
    }
    let cut: String = s.chars().take(space.saturating_sub(3)).collect();
    format!("{cut}{}", ".".repeat(space.min(3)))
}

/// Color of a span row: red on error, grey while it runs, cyan for remote calls, yellow for
/// cache hits.
fn color(span: &SpanData) -> (&'static str, &'static str) {
    let on = |key: &str| span.tags.get(key).is_some_and(|v| v == true);
    if span.error.is_some() {
        RED
    } else if span.duration.is_none() {
        GREY
    } else if on("remoteCall") {
        CYAN
    } else if on("fromCache") {
        YELLOW
    } else {
        ("", "")
    }
}

impl ConsoleExporter {
    fn gauge(&self, main: &SpanData, span: &SpanData, width: usize) -> String {
        gauge_parts(main, span, width, |dots| self.paint(&[GREY], dots))
    }
}

fn gauge_parts(
    main: &SpanData,
    span: &SpanData,
    width: usize,
    grey: impl Fn(&str) -> String,
) -> String {
    let total = main.finish_time.unwrap_or(main.start_time) - main.start_time;
    let at = |t: f64| ((t - main.start_time) / total * 100.0).min(100.0);
    let (start, stop) = match (total > 0.0, span.finish_time) {
        (true, Some(finish)) => (at(span.start_time), at(finish)),
        _ => (0.0, 100.0),
    };
    let p1 = (width as f64 * start / 100.0) as usize;
    let p2 = ((width as f64 * stop / 100.0) as usize)
        .saturating_sub(p1)
        .max(1);
    let p3 = width.saturating_sub(p1 + p2);
    format!(
        "{}{}{}{}{}",
        grey("["),
        grey(&".".repeat(p1)),
        "■".repeat(p2),
        grey(&".".repeat(p3)),
        grey("]")
    )
}

/// `humanize` of Moleculer: whole units, the largest one that fits.
fn humanize(ms: f64) -> String {
    const UNITS: [(&str, f64); 6] = [
        ("h", 3_600_000.0),
        ("m", 60_000.0),
        ("s", 1000.0),
        ("ms", 1.0),
        ("\u{3bc}s", 1e-3),
        ("ns", 1e-6),
    ];
    UNITS
        .iter()
        .find(|(_, divisor)| ms / divisor >= 1.0)
        .map_or_else(
            || "now".into(),
            |(unit, divisor)| format!("{}{unit}", (ms / divisor).floor()),
        )
}
