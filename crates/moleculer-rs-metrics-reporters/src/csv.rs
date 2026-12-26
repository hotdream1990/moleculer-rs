// Ported from moleculerjs/moleculer src/metrics/reporters/csv.js

use std::{
    fs::{self, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use moleculer_rs_core::{
    BoxFuture, Error, Result, ServiceBroker,
    metrics::{MetricFilter, MetricRegistry, MetricsReporter},
};
use serde_json::Value;

use crate::{
    common::{Changes, Naming, Ticker, js_text, naming_setters},
    csv_row::{labels_text, row},
};

/// How the rows are split into files.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum CsvMode {
    /// One file per metric.
    #[default]
    Metric,
    /// One file per metric and label set.
    Label,
}

type FileNamer = Arc<dyn Fn(&str, &Value, &Value) -> PathBuf + Send + Sync>;
type RowFormatter = Arc<dyn Fn(&mut Vec<String>, &mut Vec<String>, &Value, &Value) + Send + Sync>;

/// Appends the changed metric values to CSV files now and then, as Moleculer's `CSV` reporter:
/// into `./reports/metrics` every 5 s, one file per metric.
pub struct CsvReporter {
    folder: PathBuf,
    delimiter: String,
    row_delimiter: String,
    mode: CsvMode,
    interval: Duration,
    filter: MetricFilter,
    naming: Naming,
    filename_formatter: Option<FileNamer>,
    row_formatter: Option<RowFormatter>,
    ticker: Ticker,
}

impl std::fmt::Debug for CsvReporter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CsvReporter")
            .field("folder", &self.folder)
            .field("interval", &self.interval)
            .finish_non_exhaustive()
    }
}

impl Default for CsvReporter {
    fn default() -> Self {
        Self {
            folder: "./reports/metrics".into(),
            delimiter: ",".into(),
            row_delimiter: "\n".into(),
            mode: CsvMode::Metric,
            interval: Duration::from_secs(5),
            filter: MetricFilter::default(),
            naming: Naming::default(),
            filename_formatter: None,
            row_formatter: None,
            ticker: Ticker::default(),
        }
    }
}

impl CsvReporter {
    /// The reporter with Moleculer's defaults.
    pub fn new() -> Self {
        Self::default()
    }

    /// Folder of the files.
    pub fn folder(mut self, folder: impl Into<PathBuf>) -> Self {
        self.folder = folder.into();
        self
    }

    /// Text between the fields.
    pub fn delimiter(mut self, delimiter: impl Into<String>) -> Self {
        self.delimiter = delimiter.into();
        self
    }

    /// Text after each row.
    pub fn row_delimiter(mut self, delimiter: impl Into<String>) -> Self {
        self.row_delimiter = delimiter.into();
        self
    }

    /// One file per metric or per label set.
    pub fn mode(mut self, mode: CsvMode) -> Self {
        self.mode = mode;
        self
    }

    /// Time between two writes; zero turns writing off.
    pub fn interval(mut self, interval: Duration) -> Self {
        self.interval = interval;
        self
    }

    /// Which metrics to write.
    pub fn filter(mut self, filter: MetricFilter) -> Self {
        self.filter = filter;
        self
    }

    naming_setters!();

    /// Picks the file from the formatted metric name, the metric and the series item.
    pub fn filename_formatter(
        mut self,
        f: impl Fn(&str, &Value, &Value) -> PathBuf + Send + Sync + 'static,
    ) -> Self {
        self.filename_formatter = Some(Arc::new(f));
        self
    }

    /// Changes a row before it is written: gets the data, the headers, the metric and the item.
    pub fn row_formatter(
        mut self,
        f: impl Fn(&mut Vec<String>, &mut Vec<String>, &Value, &Value) + Send + Sync + 'static,
    ) -> Self {
        self.row_formatter = Some(Arc::new(f));
        self
    }

    fn filename(&self, name: &str, metric: &Value, item: &Value) -> PathBuf {
        if let Some(f) = &self.filename_formatter {
            return f(name, metric, item);
        }
        match self.mode {
            CsvMode::Metric => self.folder.join(format!("{name}.csv")),
            CsvMode::Label => {
                let labels = labels_text(metric, &item["labels"], &self.naming);
                let sep = if labels.is_empty() { "" } else { "--" };
                self.folder
                    .join(name)
                    .join(format!("{name}{sep}{labels}.csv"))
            }
        }
    }

    fn flush(&self, registry: &MetricRegistry, changes: &mut Changes) {
        for metric in registry.list(&self.filter).as_array().into_iter().flatten() {
            let name = self.naming.metric(&js_text(&metric["name"]));
            for item in metric["values"].as_array().into_iter().flatten() {
                let key = format!(
                    "{}|{}",
                    js_text(&metric["name"]),
                    labels_text(metric, &item["labels"], &self.naming)
                );
                if !changes.changed(key, item) {
                    continue;
                }
                let Some((mut headers, mut data)) = row(&name, metric, item) else {
                    continue;
                };
                if let Some(f) = &self.row_formatter {
                    f(&mut data, &mut headers, metric, item);
                }
                self.write_row(&self.filename(&name, metric, item), &headers, &data);
            }
        }
    }

    /// The fields joined by the delimiter; one that holds a delimiter, a quote or a line break
    /// is quoted, so a label value cannot start a new field or row.
    fn join(&self, fields: &[String]) -> String {
        let quote = |f: &String| {
            let holds = |d: &str| !d.is_empty() && f.contains(d);
            if f.contains(['"', '\n', '\r']) || holds(&self.delimiter) || holds(&self.row_delimiter)
            {
                return format!("\"{}\"", f.replace('"', "\"\""));
            }
            f.clone()
        };
        let fields: Vec<_> = fields.iter().map(quote).collect();
        fields.join(&self.delimiter)
    }

    fn write_row(&self, path: &Path, headers: &[String], fields: &[String]) {
        let write = || -> std::io::Result<()> {
            if let Some(dir) = path.parent() {
                fs::create_dir_all(dir)?;
            }
            let new = !path.exists();
            let mut file = OpenOptions::new().create(true).append(true).open(path)?;
            if new {
                write!(file, "{}{}", self.join(headers), self.row_delimiter)?;
            }
            write!(file, "{}{}", self.join(fields), self.row_delimiter)
        };
        if let Err(err) = write() {
            tracing::error!(%err, file = %path.display(), "unable to write metrics values");
        }
    }
}

impl MetricsReporter for CsvReporter {
    fn start(&self, registry: MetricRegistry, _broker: ServiceBroker) -> BoxFuture<Result<()>> {
        let this = Arc::new(Self {
            folder: std::path::absolute(&self.folder).unwrap_or_else(|_| self.folder.clone()),
            delimiter: self.delimiter.clone(),
            row_delimiter: self.row_delimiter.clone(),
            mode: self.mode,
            interval: self.interval,
            filter: self.filter.clone(),
            naming: self.naming.clone(),
            filename_formatter: self.filename_formatter.clone(),
            row_formatter: self.row_formatter.clone(),
            ticker: Ticker::default(),
        });
        let created = fs::create_dir_all(&this.folder);
        let mut changes = Changes::default();
        self.ticker.start(self.interval, move || {
            this.flush(&registry, &mut changes);
            std::future::ready(())
        });
        Box::pin(async move {
            created.map_err(|e| {
                Error::server(format!("CSV metric reporter cannot create the folder: {e}"))
            })
        })
    }

    fn stop(&self) -> BoxFuture<Result<()>> {
        self.ticker.stop();
        Box::pin(async { Ok(()) })
    }
}
