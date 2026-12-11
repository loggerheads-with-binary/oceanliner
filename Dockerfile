# syntax=docker/dockerfile:1.7
#
# Reproducible test + benchmark environment (Linux, built from source, tests run against the *wheel*).
#
#   docker compose run --rm tests                 # full test suite (simulator, hypothesis, matrices, threads, logging)
#   docker compose run --rm tests pytest -m slow  # the 1M-message soak
#   scripts/bench.sh                              # comparative benchmarks vs Redis/ZeroMQ/pypubsub/... -> ./benchmarks
#
# Stages: build (Rust + maturin -> wheel) -> test (wheel + pytest stack) -> bench (test + broker clients + charts)

FROM python:3.12-slim-bookworm AS build
RUN apt-get update \
 && apt-get install -y --no-install-recommends curl build-essential ca-certificates \
 && rm -rf /var/lib/apt/lists/*
RUN curl -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal
ENV PATH=/root/.cargo/bin:$PATH
RUN pip install --no-cache-dir maturin
WORKDIR /src
COPY Cargo.toml Cargo.lock pyproject.toml README.md ./
COPY src ./src
COPY python ./python
RUN --mount=type=cache,target=/root/.cargo/registry \
    --mount=type=cache,target=/src/target \
    maturin build --release --out /wheels

FROM python:3.12-slim-bookworm AS test
COPY --from=build /wheels /wheels
RUN pip install --no-cache-dir /wheels/*.whl \
    pytest pytest-asyncio pytest-xdist pytest-timeout hypothesis pydantic
WORKDIR /app
COPY pyproject.toml ./
COPY tests ./tests
ENV OCEANLINER_LOG=off PYTHONUNBUFFERED=1
CMD ["pytest", "-n", "auto", "-m", "not slow", "-p", "no:cacheprovider", "--sim-seeds", "300", "--hypothesis-examples", "300"]

FROM test AS bench
# hdrhistogram has no wheel for every platform (e.g. linux/arm64): it compiles a small C extension
RUN apt-get update && apt-get install -y --no-install-recommends gcc libc6-dev && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir pyzmq pypubsub blinker redis hdrhistogram matplotlib numpy
COPY bench ./bench
CMD ["sh", "-c", "python -m bench.compare --out /out && python -m bench.charts /out/results.json /out/charts"]
