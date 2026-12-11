//! `tracing` logging, straight to stderr (no GIL). Level: `OCEANLINER_LOG`
//! (default info). Format: `OCEANLINER_LOG_FORMAT` = text | json. Both can be
//! changed at any time with `init_logging`.

use once_cell::sync::OnceCell;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use tracing::level_filters::LevelFilter;
use tracing_subscriber::layer::{Layered, SubscriberExt};
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::{fmt, reload, EnvFilter, Layer, Registry};

type Base = Layered<reload::Layer<EnvFilter, Registry>, Registry>;
type Out = Box<dyn Layer<Base> + Send + Sync>;

static HANDLE: OnceCell<reload::Handle<EnvFilter, Registry>> = OnceCell::new();
static FMT_HANDLE: OnceCell<reload::Handle<Out, Base>> = OnceCell::new();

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

fn make_out(format: &str) -> Result<Out, String> {
    let writer = fmt::layer().with_writer(std::io::stderr);
    match format {
        "text" => Ok(writer.boxed()),
        "json" => Ok(writer.json().with_current_span(false).boxed()),
        other => Err(format!(
            "invalid log format '{other}' — expected text or json"
        )),
    }
}

fn install(level: &str, format: Option<&str>) -> Result<(), String> {
    // OCEANLINER_LOG, when set, overrides the programmatic level.
    let filter = EnvFilter::builder()
        .with_default_directive(parse_level(level)?.into())
        .with_env_var("OCEANLINER_LOG")
        .from_env_lossy();
    let env_format = std::env::var("OCEANLINER_LOG_FORMAT").unwrap_or_else(|_| "text".into());
    let out = make_out(format.unwrap_or(&env_format))?; // validate before touching anything

    if let (Some(h), Some(fh)) = (HANDLE.get(), FMT_HANDLE.get()) {
        h.reload(filter).map_err(|e| e.to_string())?;
        if format.is_some() {
            fh.reload(out).map_err(|e| e.to_string())?;
        }
        return Ok(());
    }

    let (filter_layer, handle) = reload::Layer::new(filter);
    let (out_layer, fmt_handle) = reload::Layer::new(out);
    tracing_subscriber::registry()
        .with(filter_layer)
        .with(out_layer)
        .try_init()
        .map_err(|e| format!("tracing init failed: {e}"))?;
    let _ = HANDLE.set(handle);
    let _ = FMT_HANDLE.set(fmt_handle);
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
