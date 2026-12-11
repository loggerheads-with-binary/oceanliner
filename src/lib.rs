//! `oceanliner` — named in-process pub/sub for Python.

use pyo3::prelude::*;

mod logging;
mod sync_pubsub;
mod sync_registry;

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
    m.add_function(wrap_pyfunction!(logging::init_logging, m)?)?;
    Ok(())
}
