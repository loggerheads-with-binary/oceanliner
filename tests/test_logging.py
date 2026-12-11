import pytest

import oceanliner as o


def test_bad_level_and_format():
    with pytest.raises(ValueError):
        o.configure_logging("loud")
    o.configure_logging("warn")  # idempotent, level only after first init
