# Guides

Task-focused pages. Each one assumes you have read the {doc}`../quickstart`.

::::{grid} 1 1 2 2
:gutter: 3

:::{grid-item-card} Async
:link: async
:link-type: doc
`async_publisher`, `async_subscriber`, and how they differ from the sync API.
:::

:::{grid-item-card} Object channels
:link: objects
:link-type: doc
Pass any Python object with no pickling or copying.
:::

:::{grid-item-card} Closing channels
:link: closing
:link-type: doc
`close`, `reopen`, tombstones, and publisher-gone detection.
:::

:::{grid-item-card} Slow subscribers
:link: slow-subscribers
:link-type: doc
Capacity, dropped messages, lag errors and lossless publishing.
:::

:::{grid-item-card} Logging
:link: logging
:link-type: doc
Configure Rust `tracing` output from Python or the environment.
:::
::::
