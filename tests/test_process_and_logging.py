"""Process-boundary and logging tests (logging needs a fresh interpreter: it initialises once per process)."""

import json
import os
import subprocess
import sys
import textwrap

import pytest

ENV = {k: v for k, v in os.environ.items() if not k.startswith("OCEANLINER_")}


def run(code, **env):
    p = subprocess.run(
        [sys.executable, "-c", textwrap.dedent(code)], capture_output=True, text=True, timeout=60, env={**ENV, **env}
    )
    return p


def json_events(stderr):
    return [json.loads(l) for l in stderr.splitlines() if l.startswith("{")]


def test_channels_do_not_cross_process_boundaries():
    p = run(
        """
        import oceanliner as o
        sub = o.subscriber("shared-name")
        try:
            sub.recv_timeout(200)
        except TimeoutError:
            print("isolated")
        """
    )
    assert p.stdout.strip() == "isolated"


def test_registry_is_per_process_and_fresh_in_children():
    p = run("import oceanliner as o; print(o.list_channels(), o.list_closed(), o.async_list_channels())")
    assert p.stdout.strip() == "[] [] []"


EVENTS = [
    ("o.subscriber('n').name", "Subscriber attached", "INFO", {"name", "subscriber_count", "capacity"}),
    ("o.publisher('n').name", "Publisher attached", "INFO", {"name", "publisher_count"}),
    ("o.publisher('n').name", "Channel slot created", "INFO", {"name"}),
    ("o.close('n')", "Channel closed", "INFO", {"name"}),
    ("(o.close('n'), o.reopen('n'))", "Channel reopened", "INFO", {"name"}),
    ("(o.close('n'), o.sweep_closed(0))", "Swept closed channels", "INFO", {"removed"}),
    ("o.publisher('n').detach()", "Channel slot GC'd", "INFO", {"name"}),
    ("o.async_subscriber('n')", "Async subscriber attached", "INFO", {"name", "subscriber_count"}),
    ("o.async_publisher('n')", "Async publisher attached", "INFO", {"name", "publisher_count"}),
    ("o.async_publisher('n')", "Async channel created", "INFO", {"name", "capacity"}),
]


@pytest.mark.parametrize("expr,msg,level,fields", EVENTS, ids=[e[1] for e in EVENTS])
def test_info_events_json(expr, msg, level, fields):
    p = run(f"import oceanliner as o; keep = {expr}", OCEANLINER_LOG="info", OCEANLINER_LOG_FORMAT="json")
    evs = [e for e in json_events(p.stderr) if e["fields"].get("message") == msg]
    assert evs, p.stderr
    assert evs[0]["level"] == level
    assert fields <= set(evs[0]["fields"]), evs[0]


def test_debug_events_publish_fields_json():
    p = run(
        "import oceanliner as o; s=o.subscriber('n'); p=o.publisher('n'); p.publish(b'abc'); p.detach(); s.detach()",
        OCEANLINER_LOG="debug", OCEANLINER_LOG_FORMAT="json",
    )
    by = {e["fields"].get("message"): e["fields"] for e in json_events(p.stderr)}
    assert by["Message published"]["bytes"] == 3 and by["Message published"]["sent"] == 1
    assert "remaining_publishers" in by["Publisher dropped"]
    assert "remaining_subscribers" in by["Subscriber dropped"]


def test_warn_when_buffer_full_is_rate_limited_to_powers_of_two():
    p = run(
        "import oceanliner as o; s=o.subscriber('n',1); p=o.publisher('n'); [p.publish(b'x') for _ in range(100)]",
        OCEANLINER_LOG="warn", OCEANLINER_LOG_FORMAT="json",
    )
    warns = [e for e in json_events(p.stderr) if "buffer full" in e["fields"].get("message", "")]
    assert [w["fields"]["dropped"] for w in warns] == [1, 2, 4, 8, 16, 32, 64]
    assert all(w["level"] == "WARN" for w in warns)


def test_warn_on_async_lag():
    p = run(
        """
        import asyncio, oceanliner as o
        async def go():
            s = o.async_subscriber('n', 2); p = o.async_publisher('n', 2)
            for _ in range(5): p.publish_sync(b'x')
            try: await s.recv()
            except o.SubscriberLagError: pass
        asyncio.run(go())
        """,
        OCEANLINER_LOG="warn", OCEANLINER_LOG_FORMAT="json",
    )
    ev = [e for e in json_events(p.stderr) if "lagged" in e["fields"].get("message", "")]
    assert ev and ev[0]["fields"]["lagged_by"] == 3


@pytest.mark.parametrize("level,expect_info,expect_warn", [("off", False, False), ("error", False, False), ("warn", False, True), ("info", True, True), ("debug", True, True)])
def test_env_level_filters(level, expect_info, expect_warn):
    p = run(
        "import oceanliner as o; s=o.subscriber('n',1); p=o.publisher('n'); p.publish(b'x'); p.publish(b'x')",
        OCEANLINER_LOG=level, OCEANLINER_LOG_FORMAT="json",
    )
    msgs = [e["fields"].get("message", "") for e in json_events(p.stderr)]
    assert any("attached" in m for m in msgs) == expect_info
    assert any("buffer full" in m for m in msgs) == expect_warn


def test_text_format_is_not_json():
    p = run("import oceanliner as o; o.subscriber('n')", OCEANLINER_LOG="info", OCEANLINER_LOG_FORMAT="text")
    assert "Subscriber attached" in p.stderr and not p.stderr.lstrip().startswith("{")


def test_configure_logging_sets_level_and_format_at_runtime():
    p = run("import oceanliner as o; o.configure_logging('info', 'json'); o.subscriber('n')")
    assert any(e["fields"].get("message") == "Subscriber attached" for e in json_events(p.stderr))


def test_configure_logging_can_switch_level_and_format_repeatedly():
    p = run(
        """
        import oceanliner as o
        o.configure_logging('error', 'json'); o.subscriber('a')   # filtered out
        o.configure_logging('info', 'json'); o.subscriber('b')    # json
        o.configure_logging('info', 'text'); o.subscriber('c')    # text
        o.configure_logging('info'); o.subscriber('d')            # format untouched: text
        """
    )
    lines = p.stderr.splitlines()
    assert [bool(l.startswith("{")) for l in lines if "Subscriber attached" in l] == [True, False, False]
    assert not any('"a"' in l or "name=a" in l for l in lines)


def test_env_var_overrides_programmatic_level():
    p = run("import oceanliner as o; o.configure_logging('debug', 'json'); o.subscriber('n')", OCEANLINER_LOG="error")
    assert p.stderr.strip() == ""


@pytest.mark.parametrize("bad", ["loud", "", "INFOX", "5"])
def test_invalid_level_is_valueerror(bad):
    p = run(f"import oceanliner as o\ntry: o.configure_logging({bad!r})\nexcept ValueError as e: print('ValueError')")
    assert p.stdout.strip() == "ValueError"


@pytest.mark.parametrize("bad", ["yaml", "", "JSON "])
def test_invalid_format_is_valueerror_and_changes_nothing(bad):
    p = run(
        f"import oceanliner as o\ntry: o.configure_logging('info', {bad!r})\nexcept ValueError: print('ValueError')\no.subscriber('n')",
        OCEANLINER_LOG="warn",
    )
    assert p.stdout.strip() == "ValueError"


def test_log_events_never_contain_payload_bytes():
    p = run(
        "import oceanliner as o; s=o.subscriber('n'); o.publisher('n').publish(b'SECRET-PAYLOAD')",
        OCEANLINER_LOG="trace", OCEANLINER_LOG_FORMAT="json",
    )
    assert "SECRET-PAYLOAD" not in p.stderr
