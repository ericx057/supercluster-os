from __future__ import annotations

import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import Any

import pytest

from supercluster_data_sdk import (
    Client,
    DataPlaneError,
    ErrorCode,
    Quarantined,
    ResultTooLarge,
)


class _StubHandler(BaseHTTPRequestHandler):
    def log_message(self, *_: Any) -> None:
        pass

    def _send(self, status: int, body: dict) -> None:
        raw = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def _send_raw(self, status: int, raw: bytes, content_type: str) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def _serve_next(self) -> None:
        entry = self.server.responses.pop(0)  # type: ignore[attr-defined]
        if len(entry) == 2:
            status, body = entry
            self._send(status, body)
        else:
            status, raw, ct = entry
            self._send_raw(status, raw, ct)

    def do_POST(self) -> None:  # noqa: N802
        length = int(self.headers.get("Content-Length", 0))
        self.rfile.read(length)
        self._serve_next()

    def do_GET(self) -> None:  # noqa: N802
        self._serve_next()


def _start_stub(responses: list) -> tuple[HTTPServer, str]:
    server = HTTPServer(("127.0.0.1", 0), _StubHandler)
    server.responses = list(responses)  # type: ignore[attr-defined]
    t = threading.Thread(target=server.serve_forever, daemon=True)
    t.start()
    port = server.server_address[1]
    return server, f"http://127.0.0.1:{port}"


class TestCleanJobStatusError:
    def test_unknown_code_40_raises_generic_DataPlaneError(self) -> None:
        server, base = _start_stub([(400, {"code": 40, "message": "halted"})])
        try:
            c = Client(base_url=base, token="tok")
            with pytest.raises(DataPlaneError) as exc_info:
                c.clean_job_status(job_id="j1", tenant="t1")
            err = exc_info.value
            assert err.code == 40
            assert "halted" in err.reason
        finally:
            server.shutdown()

    def test_result_too_large_raises_ResultTooLarge(self) -> None:
        server, base = _start_stub([(400, {"code": 6, "message": "too big"})])
        try:
            c = Client(base_url=base, token="tok")
            with pytest.raises(ResultTooLarge):
                c.clean_job_status(job_id="j1", tenant="t1")
        finally:
            server.shutdown()

    def test_non_2xx_always_raises(self) -> None:
        server, base = _start_stub([(500, {"code": 99, "message": "internal"})])
        try:
            c = Client(base_url=base, token="tok")
            with pytest.raises(DataPlaneError):
                c.clean_job_status(job_id="j2", tenant="t2")
        finally:
            server.shutdown()


_HAPPY_STATUS = {
    "id": "job-abc",
    "tenant": "acme",
    "state": "done",
    "mode": "apply",
    "chunks_total": 10,
    "chunks_done": 10,
    "applied": 99,
    "halted": False,
}


class TestCleanJobStatusHappy:
    def test_happy_path_returns_parsed_dto(self) -> None:
        server, base = _start_stub([(200, _HAPPY_STATUS)])
        try:
            c = Client(base_url=base, token="tok")
            result = c.clean_job_status(job_id="job-abc", tenant="acme")
            assert result["id"] == "job-abc"
            assert result["state"] == "done"
            assert result["chunks_total"] == 10
            assert result["halted"] is False
        finally:
            server.shutdown()

    def test_missing_optional_fields_handled_gracefully(self) -> None:
        minimal = {"id": "j3", "tenant": "t", "state": "running", "halted": False}
        server, base = _start_stub([(200, minimal)])
        try:
            c = Client(base_url=base, token="tok")
            result = c.clean_job_status(job_id="j3", tenant="t")
            assert result["id"] == "j3"
            assert result.get("sealed_root") is None
        finally:
            server.shutdown()

    def test_bearer_token_sent(self) -> None:

        captured_headers: dict[str, str] = {}

        class CapturingHandler(_StubHandler):
            def do_GET(self) -> None:  # noqa: N802
                captured_headers["auth"] = self.headers.get("Authorization", "")
                self._send(200, _HAPPY_STATUS)

        server = HTTPServer(("127.0.0.1", 0), CapturingHandler)
        t = threading.Thread(target=server.serve_forever, daemon=True)
        t.start()
        port = server.server_address[1]
        try:
            c = Client(base_url=f"http://127.0.0.1:{port}", token="my-secret-token")
            c.clean_job_status(job_id="j1", tenant="t1")
            assert captured_headers["auth"] == "Bearer my-secret-token"
        finally:
            server.shutdown()


_HAPPY_PROFILE = {
    "metrics": [
        {"family": "nulls", "column": "email", "value": 0.02, "passed": True},
    ]
}


class TestProfile:
    def test_happy_path_returns_metrics(self) -> None:
        server, base = _start_stub([(200, _HAPPY_PROFILE)])
        try:
            c = Client(base_url=base, token="tok")
            result = c.profile(
                tenant="t",
                source="s",
                region="us-east-1",
                ruleset_name="default",
                ruleset_version=1,
            )
            assert isinstance(result["metrics"], list)
            assert result["metrics"][0]["column"] == "email"
            assert result["metrics"][0]["passed"] is True
        finally:
            server.shutdown()

    def test_error_response_raises(self) -> None:
        server, base = _start_stub([(403, {"code": 1, "message": "denied"})])
        try:
            c = Client(base_url=base, token="tok")
            with pytest.raises(DataPlaneError) as exc_info:
                c.profile(
                    tenant="t",
                    source="s",
                    region="r",
                    ruleset_name="n",
                    ruleset_version=1,
                )
            assert exc_info.value.code == 1
        finally:
            server.shutdown()


_HAPPY_PREVIEW = {
    "result": {
        "tenant_id": "acme",
        "source_id": "src-1",
        "object": "users",
        "sample_size": 100,
        "columns": [{"column": "email", "changed": 3, "quarantined": 1}],
        "quarantined_rows": 1,
    }
}


class TestCleansePreview:
    def test_happy_path_returns_result(self) -> None:
        server, base = _start_stub([(200, _HAPPY_PREVIEW)])
        try:
            c = Client(base_url=base, token="tok")
            result = c.cleanse_preview(
                tenant="acme",
                operator_id="op-1",
                name="clean-v1",
                version=2,
            )
            r = result["result"]
            assert r["tenant_id"] == "acme"
            assert r["sample_size"] == 100
            assert r["columns"][0]["column"] == "email"
        finally:
            server.shutdown()

    def test_error_response_raises(self) -> None:
        server, base = _start_stub([(400, {"code": 19, "message": "quarantined"})])
        try:
            c = Client(base_url=base, token="tok")
            with pytest.raises(Quarantined):
                c.cleanse_preview(
                    tenant="t",
                    operator_id="op",
                    name="n",
                    version=1,
                )
        finally:
            server.shutdown()


class TestGarbledErrorBody:
    def test_non_json_error_body_502_raises_DataPlaneError_INTERNAL_ERROR(self) -> None:
        html_body = b"<html>502 Bad Gateway</html>"
        server, base = _start_stub([(502, html_body, "text/html")])
        try:
            c = Client(base_url=base, token="tok")
            with pytest.raises(DataPlaneError) as exc_info:
                c.clean_job_status(job_id="j1", tenant="t1")
            err = exc_info.value
            assert err.code == int(ErrorCode.INTERNAL_ERROR), (
                f"expected code {int(ErrorCode.INTERNAL_ERROR)} (INTERNAL_ERROR), got {err.code}"
            )
        finally:
            server.shutdown()


class TestSecurityRegressions:
    def test_clean_job_status_encodes_job_id(self) -> None:
        captured: dict[str, str] = {}

        class _CapturePath(_StubHandler):
            def do_GET(self) -> None:  # noqa: N802
                captured["path"] = self.path
                self._serve_next()

        server = HTTPServer(("127.0.0.1", 0), _CapturePath)
        server.responses = [(200, _HAPPY_STATUS)]  # type: ignore[attr-defined]
        t = threading.Thread(target=server.serve_forever, daemon=True)
        t.start()
        base = f"http://127.0.0.1:{server.server_address[1]}"
        try:
            c = Client(base_url=base, token="tok")
            c.clean_job_status(job_id="../../v1/catalog?tenant=evil#", tenant="acme")
            assert "%2F" in captured["path"]
            assert "../" not in captured["path"]
        finally:
            server.shutdown()

    def test_case_insensitive_https_requires_mtls_and_rejects_bad_scheme(self) -> None:
        with pytest.raises(ValueError):
            Client(base_url="HTTPS://gateway.example.com", token="tok")
        with pytest.raises(ValueError):
            Client(base_url="file:///etc/passwd", token="tok")

    def test_202_approval_required_envelope_raises(self) -> None:
        server, base = _start_stub([(202, {"code": 10, "message": "approval needed"})])
        try:
            c = Client(base_url=base, token="tok")
            with pytest.raises(DataPlaneError) as exc_info:
                c.clean_job_status(job_id="j1", tenant="t1")
            assert exc_info.value.code == int(ErrorCode.APPROVAL_REQUIRED)
        finally:
            server.shutdown()

    def test_from_error_rejects_bool_code_and_handles_bad_retry_after(self) -> None:
        from supercluster_data_sdk import RateLimited, from_error

        assert from_error({"code": True, "message": "x"}) is None
        err = from_error({"code": 2, "message": "slow down", "retry_after_ms": "soon"})
        assert isinstance(err, RateLimited)
        assert err.retry_after_ms == 0
