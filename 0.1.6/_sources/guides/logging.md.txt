# Logging

Rust `tracing` events go straight to stderr. No GIL is involved.

```python
oceanliner.configure_logging(level="DEBUG", fmt="json")   # fmt: "text" (default) | "json"
```

| Variable                | Default | Effect                                      |
|-------------------------|---------|---------------------------------------------|
| `OCEANLINER_LOG`        | `info`  | Level filter; overrides `configure_logging` |
| `OCEANLINER_LOG_FORMAT` | `text`  | `text` or `json` (fixed by the first init)  |
