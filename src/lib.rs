//! `oceanliner` — named in-process pub/sub for Python.

use pyo3::prelude::*;

mod async_pubsub;
mod async_registry;
mod logging;
mod registry;
mod sync_pubsub;
mod sync_registry;

/// Test seam: move the registry's clock forward (used for closed-name ages).
#[pyfunction]
fn _advance_clock(seconds: f64) -> PyResult<()> {
    let d = std::time::Duration::try_from_secs_f64(seconds)
        .map_err(|_| pyo3::exceptions::PyValueError::new_err("seconds must be a finite, non-negative number"))?;
    registry::advance_clock(d);
    Ok(())
}

#[pymodule]
fn oceanliner(m: &Bound<'_, PyModule>) -> PyResult<()> {
    logging::init_from_env();
    let py = m.py();

    m.add_class::<sync_pubsub::SyncPublisher>()?;
    m.add_class::<sync_pubsub::SyncSubscriber>()?;
    m.add("OceanError", py.get_type_bound::<sync_pubsub::OceanError>())?;
    m.add("ChannelClosedError", py.get_type_bound::<sync_pubsub::ChannelClosedError>())?;
    m.add("PublishersGoneError", py.get_type_bound::<sync_pubsub::PublishersGoneError>())?;

    m.add_function(wrap_pyfunction!(sync_pubsub::publisher, m)?)?;
    m.add_function(wrap_pyfunction!(sync_pubsub::subscriber, m)?)?;
    m.add_function(wrap_pyfunction!(sync_pubsub::close_channel, m)?)?;
    m.add_function(wrap_pyfunction!(sync_pubsub::reopen, m)?)?;
    m.add_function(wrap_pyfunction!(sync_pubsub::sweep_closed, m)?)?;
    m.add_function(wrap_pyfunction!(sync_pubsub::list_channels, m)?)?;
    m.add_function(wrap_pyfunction!(sync_pubsub::list_closed, m)?)?;
    m.add_class::<async_pubsub::AsyncPublisher>()?;
    m.add_class::<async_pubsub::AsyncSubscriber>()?;
    m.add("SubscriberLagError", py.get_type_bound::<async_pubsub::SubscriberLagError>())?;
    m.add_function(wrap_pyfunction!(async_pubsub::async_publisher, m)?)?;
    m.add_function(wrap_pyfunction!(async_pubsub::async_subscriber, m)?)?;
    m.add_function(wrap_pyfunction!(async_pubsub::async_close, m)?)?;
    m.add_function(wrap_pyfunction!(async_pubsub::async_reopen, m)?)?;
    m.add_function(wrap_pyfunction!(async_pubsub::async_sweep_closed, m)?)?;
    m.add_function(wrap_pyfunction!(async_pubsub::async_list_channels, m)?)?;
    m.add_function(wrap_pyfunction!(async_pubsub::async_list_closed, m)?)?;
    m.add_function(wrap_pyfunction!(logging::init_logging, m)?)?;
    m.add_function(wrap_pyfunction!(_advance_clock, m)?)?;
    Ok(())
}
