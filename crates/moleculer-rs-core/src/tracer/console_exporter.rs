// Ported from moleculerjs/moleculer src/tracing/exporters/console.js

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use super::{Exporter, SpanData};

/// Prints each finished trace as a tree with a timeline gauge, without colors.
pub struct ConsoleExporter {
    width: usize,
    gauge_width: usize,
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

    fn print(&self, spans: &HashMap<Arc<str>, Item>, id: &str) {
        let Some(main) = spans.get(id) else { return };
        let (depth, total) = measure(spans, main, 1);
        let inner = self.width - 4;
        let line = |text: &str| (self.logger)(&format!("│ {text} │"));
        let rule =
            |l: &str, r: &str| (self.logger)(&format!("{l}{}{r}", "─".repeat(self.width - 2)));
        let tail = format!(" Depth: {depth} Total: {total}");
        rule("┌", "┐");
        line(&format!(
            "{}{tail}",
            fit(&format!("ID: {id}"), inner - tail.len())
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
        let space = (self.width - 4) - gw - 3 - time.chars().count() - 1;
        let space = space.saturating_sub(indent.chars().count());
        let gauge = gauge(&main.span, span, gw);
        line(&format!("{indent}{} {time} {gauge}", fit(&caption, space)));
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
        if let Some(parent) = span.parent_id.as_ref().and_then(|p| spans.get_mut(p)) {
            parent.children.push(span.id.clone());
        }
    }

    fn span_finished(&self, span: &SpanData) {
        let mut spans = self.spans.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(item) = spans.get_mut(&span.id) {
            item.span = span.clone();
        }
        if !span
            .parent_id
            .as_ref()
            .is_some_and(|p| spans.contains_key(p))
        {
            self.print(&spans, &span.id);
            Self::remove(&mut spans, &span.id);
        }
    }

    fn stop(&self) {
        self.spans.lock().unwrap_or_else(|e| e.into_inner()).clear();
    }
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

fn gauge(main: &SpanData, span: &SpanData, width: usize) -> String {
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
    format!("[{}{}{}]", ".".repeat(p1), "■".repeat(p2), ".".repeat(p3))
}

fn humanize(ms: f64) -> String {
    if ms < 1.0 {
        format!("{:.0}µs", ms * 1000.0)
    } else if ms < 1000.0 {
        format!("{ms:.0}ms")
    } else {
        format!("{:.2}s", ms / 1000.0)
    }
}
