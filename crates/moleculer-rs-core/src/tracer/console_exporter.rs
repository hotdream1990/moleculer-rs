// Ported from moleculerjs/moleculer src/tracing/exporters/console.js

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use super::{Exporter, SpanData};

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
    spans: Mutex<HashMap<Arc<str>, Item>>,
}

struct Item {
    span: SpanData,
    children: Vec<Arc<str>>,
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
        let Some(main) = spans.get(id) else { return };
        let (depth, total) = measure(spans, main, 1);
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
        self.print_span(spans, main, main, "", None, &line);
        rule("└", "┘");
    }

    /// `last` is `None` for the root span.
    fn print_span(
        &self,
        spans: &HashMap<Arc<str>, Item>,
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
        let child_prefix = match last {
            None => String::new(),
            Some(last) => format!("{prefix}{}", if last { "  " } else { "│ " }),
        };
        let count = item.children.len();
        for (i, child) in item
            .children
            .iter()
            .filter_map(|c| spans.get(c))
            .enumerate()
        {
            self.print_span(
                spans,
                main,
                child,
                &child_prefix,
                Some(i + 1 == count),
                line,
            );
        }
    }

    fn remove(spans: &mut HashMap<Arc<str>, Item>, id: &str) {
        if let Some(item) = spans.remove(id) {
            for child in &item.children {
                Self::remove(spans, child);
            }
        }
    }
}

impl Exporter for ConsoleExporter {
    fn span_started(&self, span: &SpanData) {
        let mut spans = self.spans.lock().unwrap_or_else(|e| e.into_inner());
        spans.insert(
            span.id.clone(),
            Item {
                span: span.clone(),
                children: Vec::new(),
            },
        );
        if let Some(parent) = parent_of(span).and_then(|p| spans.get_mut(p)) {
            parent.children.push(span.id.clone());
        }
    }

    fn span_finished(&self, span: &SpanData) {
        let mut spans = self.spans.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(item) = spans.get_mut(&span.id) {
            item.span = span.clone();
        }
        if !parent_of(span).is_some_and(|p| spans.contains_key(p)) {
            self.print(&spans, &span.id);
            Self::remove(&mut spans, &span.id);
        }
    }

    fn stop(&self) {
        self.spans.lock().unwrap_or_else(|e| e.into_inner()).clear();
    }
}

/// The parent of a span; a span that names itself has none, or its tree would never end.
fn parent_of(span: &SpanData) -> Option<&Arc<str>> {
    span.parent_id.as_ref().filter(|p| **p != span.id)
}

fn measure(spans: &HashMap<Arc<str>, Item>, item: &Item, level: usize) -> (usize, usize) {
    item.children
        .iter()
        .filter_map(|c| spans.get(c))
        .map(|c| measure(spans, c, level + 1))
        .fold((level, 1), |(d, t), (cd, ct)| (d.max(cd), t + ct))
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
