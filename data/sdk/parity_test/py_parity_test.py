"""ErrorCode parity against errorcodes.json, shared with the Go and TS SDKs."""

import json
import sys
import pathlib
import pytest

_SDK_DIR = str(pathlib.Path(__file__).resolve().parent.parent / "python")
if _SDK_DIR not in sys.path:
    sys.path.insert(0, _SDK_DIR)

from supercluster_data_sdk import (  # noqa: E402
    from_error,
    ResultTooLarge,
    RateLimited,
    Quarantined,
)

_FIXTURE = pathlib.Path(__file__).with_name("errorcodes.json")

_WRAPPER_MAP = {
    "ResultTooLarge": ResultTooLarge,
    "RateLimited": RateLimited,
    "Quarantined": Quarantined,
}


def _load_fixture():
    with _FIXTURE.open() as fh:
        return json.load(fh)


def pytest_generate_tests(metafunc):
    if "entry" in metafunc.fixturenames:
        entries = _load_fixture()
        ids = [f"{e['label']}(code={e['code']})" for e in entries]
        metafunc.parametrize("entry", entries, ids=ids)


def test_parity_from_error(entry):
    code = entry["code"]
    typed = entry["typed"]

    result = from_error({"code": code, "message": "parity_probe"})

    if typed is None:
        assert result is None, (
            f"code {code} ({entry['label']}): expected None, got {type(result).__name__}"
        )
    else:
        expected_cls = _WRAPPER_MAP[typed]
        assert isinstance(result, expected_cls), (
            f"code {code} ({entry['label']}): expected {typed}, got {type(result).__name__}"
        )
        assert type(result).__name__ == typed, (
            f"code {code} ({entry['label']}): class name mismatch: {type(result).__name__} != {typed}"
        )
