//! `tracing` logging, straight to stderr (no GIL). Level: `OCEANLINER_LOG`
//! (default info). Format: `OCEANLINER_LOG_FORMAT` = text | json. The format is
//! fixed on first init; later calls only change the level.

use once_cell::sync::OnceCell;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use tracing::level_filters::LevelFilter;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::{fmt, reload, EnvFilter, Layer, Registry};

static HANDLE: OnceCell<reload::Handle<EnvFilter, Registry>> = OnceCell::new();

fn parse_level(s: &str) -> Result<LevelFilter, String> {
    match s.trim().to_lowercase().as_str() {
        "trace" => Ok(LevelFilter::TRACE),
        "debug" => Ok(LevelFilter::DEBUG),
        "info" => Ok(LevelFilter::INFO),
        "warn" => Ok(LevelFilter::WARN),
        "error" => Ok(LevelFilter::ERROR),
        "off" => Ok(LevelFilter::OFF),
        other => Err(format!(
            "invalid log level '{other}' — expected one of: trace, debug, info, warn, error, off"
        )),
    }
}

fn install(level: &str, format: Option<&str>) -> Result<(), String> {
    // OCEANLINER_LOG, when set, overrides the programmatic level.
    let filter = EnvFilter::builder()
        .with_default_directive(parse_level(level)?.into())
        .with_env_var("OCEANLINER_LOG")
        .from_env_lossy();

    if let Some(handle) = HANDLE.get() {
        return handle.reload(filter).map_err(|e| e.to_string());
    }

    let format = match format {
        Some(f) => f.to_string(),
        None => std::env::var("OCEANLINER_LOG_FORMAT").unwrap_or_else(|_| "text".into()),
    };
    let writer = fmt::layer().with_writer(std::io::stderr);
    let out = match format.as_str() {
        "text" => writer.boxed(),
        "json" => writer.json().with_current_span(false).boxed(),
        other => return Err(format!("invalid log format '{other}' — expected text or json")),
    };

    let (filter_layer, handle) = reload::Layer::new(filter);
    tracing_subscriber::registry()
        .with(filter_layer)
        .with(out)
        .try_init()
        .map_err(|e| format!("tracing init failed: {e}"))?;
    let _ = HANDLE.set(handle);
    Ok(())
}

pub fn init_from_env() {
    let level = std::env::var("OCEANLINER_LOG").unwrap_or_else(|_| "info".into());
    let _ = install(&level, None);
}

#[pyfunction]
#[pyo3(signature = (level, fmt = None))]
pub fn init_logging(level: &str, fmt: Option<&str>) -> PyResult<()> {
    install(level, fmt).map_err(PyValueError::new_err)
}
