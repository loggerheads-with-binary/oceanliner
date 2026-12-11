# Design notes

- **Registry:** a process-global `name → slot` map, one instance per side. Handles
  hold an `Arc` to their slot, so `publish` never touches the map. The cost of
  the close feature is one atomic load per publish.
- **Messages** are stored once as `Arc<[u8]>` and shared across subscribers.
- **Names are garbage-collected** when no publisher or subscriber holds them.
  Closed names are kept as tombstones until `reopen` or `sweep_closed`.
- **Blocking calls** (`recv`, `publish_wait`) release the GIL.
- **Handles are in-process only.** They cannot be pickled or sent to another process.

## Building from source

Requires Rust ≥ 1.85, Python 3.10–3.14 and [maturin](https://www.maturin.rs) ≥ 1.4.

```bash
python -m venv .venv && source .venv/bin/activate
pip install maturin pytest pytest-asyncio
maturin develop --release
pytest
```

```bash
maturin build --release      # wheel only, into target/wheels/
```

## License

MIT, see [LICENSE](https://github.com/loggerheads-with-binary/oceanliner/blob/main/LICENSE).
