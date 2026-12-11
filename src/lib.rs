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
    let d = std::time::Duration::try_from_secs_f64(seconds).map_err(|_| {
        pyo3::exceptions::PyValueError::new_err("seconds must be a finite, non-negative number")
    })?;
    registry::advance_clock(d);
    Ok(())
}

#[pymodule]
fn oceanliner(m: &Bound<'_, PyModule>) -> PyResult<()> {
    logging::init_from_env();
    let py = m.py();

    m.add_class::<sync_pubsub::SyncPublisher>()?;
    m.add_class::<sync_pubsub::SyncSubscriber>()?;
    m.add_class::<sync_pubsub::SyncObjPublisher>()?;
    m.add_class::<sync_pubsub::SyncObjSubscriber>()?;
    m.add_class::<async_pubsub::AsyncPublisher>()?;
    m.add_class::<async_pubsub::AsyncSubscriber>()?;
    m.add_class::<async_pubsub::AsyncObjPublisher>()?;
    m.add_class::<async_pubsub::AsyncObjSubscriber>()?;
    m.add("OceanError", py.get_type::<sync_pubsub::OceanError>())?;
    m.add(
        "ChannelClosedError",
        py.get_type::<sync_pubsub::ChannelClosedError>(),
    )?;
    m.add(
        "PublishersGoneError",
        py.get_type::<sync_pubsub::PublishersGoneError>(),
    )?;
    m.add(
        "SubscriberLagError",
        py.get_type::<async_pubsub::SubscriberLagError>(),
    )?;

    macro_rules! add_fns {
        ($($f:path),* $(,)?) => { $( m.add_function(wrap_pyfunction!($f, m)?)?; )* };
    }
    add_fns!(
        sync_pubsub::publisher,
        sync_pubsub::subscriber,
        sync_pubsub::close,
        sync_pubsub::reopen,
        sync_pubsub::sweep_closed,
        sync_pubsub::list_channels,
        sync_pubsub::list_closed,
        sync_pubsub::object_publisher,
        sync_pubsub::object_subscriber,
        sync_pubsub::object_close,
        sync_pubsub::object_reopen,
        sync_pubsub::object_sweep_closed,
        sync_pubsub::object_list_channels,
        sync_pubsub::object_list_closed,
        async_pubsub::async_publisher,
        async_pubsub::async_subscriber,
        sync_pubsub::async_close,
        sync_pubsub::async_reopen,
        sync_pubsub::async_sweep_closed,
        sync_pubsub::async_list_channels,
        sync_pubsub::async_list_closed,
        async_pubsub::async_object_publisher,
        async_pubsub::async_object_subscriber,
        sync_pubsub::async_object_close,
        sync_pubsub::async_object_reopen,
        sync_pubsub::async_object_sweep_closed,
        sync_pubsub::async_object_list_channels,
        sync_pubsub::async_object_list_closed,
    );
    m.add_function(wrap_pyfunction!(logging::init_logging, m)?)?;
    m.add_function(wrap_pyfunction!(_advance_clock, m)?)?;
    Ok(())
}
