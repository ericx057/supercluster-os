"""HTTP/JSON client for the data-plane gateway."""
from __future__ import annotations

import json
import ssl
import urllib.request
from typing import Any, Optional
from urllib.parse import urlencode

from .result import DataPlaneError, ErrorCode, from_error


class Client:
    """Gateway client; https URLs require ca_path, cert_path and key_path (mTLS, TLS 1.3)."""

    def __init__(
        self,
        base_url: str,
        token: str,
        ca_path: Optional[str] = None,
        cert_path: Optional[str] = None,
        key_path: Optional[str] = None,
    ) -> None:
        self._base = base_url.rstrip("/")
        self._token = token
        self._ssl_ctx = self._build_ssl_ctx(base_url, ca_path, cert_path, key_path)

    def profile(
        self,
        *,
        tenant: str,
        source: str,
        region: str,
        ruleset_name: str,
        ruleset_version: int,
    ) -> dict[str, Any]:
        """POST /v1/profile — returns parsed profile metrics dict."""
        body = {
            "tenant": tenant,
            "source": source,
            "region": region,
            "ruleset_name": ruleset_name,
            "ruleset_version": ruleset_version,
        }
        return self._post("/v1/profile", body)

    def cleanse_preview(
        self,
        *,
        tenant: str,
        operator_id: str,
        name: str,
        version: int,
    ) -> dict[str, Any]:
        """POST /v1/cleanse_preview — returns parsed cleanse preview dict."""
        body = {
            "tenant": tenant,
            "operator_id": operator_id,
            "name": name,
            "version": version,
        }
        return self._post("/v1/cleanse_preview", body)

    def clean_job_status(self, *, job_id: str, tenant: str) -> dict[str, Any]:
        """GET /v1/clean_job/{id}/status?tenant={tenant} — returns job status dict."""
        query = urlencode({"tenant": tenant})
        return self._get(f"/v1/clean_job/{job_id}/status?{query}")

    def _post(self, path: str, payload: dict[str, Any]) -> dict[str, Any]:
        raw = json.dumps(payload).encode()
        req = urllib.request.Request(
            url=self._base + path,
            data=raw,
            method="POST",
            headers={
                "Authorization": f"Bearer {self._token}",
                "Content-Type": "application/json",
            },
        )
        return self._send(req)

    def _get(self, path: str) -> dict[str, Any]:
        req = urllib.request.Request(
            url=self._base + path,
            method="GET",
            headers={"Authorization": f"Bearer {self._token}"},
        )
        return self._send(req)

    def _send(self, req: urllib.request.Request) -> dict[str, Any]:
        try:
            with urllib.request.urlopen(req, context=self._ssl_ctx) as resp:
                body = resp.read()
                return json.loads(body)
        except urllib.error.HTTPError as exc:
            raw = exc.read()
            try:
                envelope = json.loads(raw)
            except Exception:
                envelope = {"code": int(ErrorCode.INTERNAL_ERROR), "message": str(exc.reason)}
            self._raise_from_envelope(envelope)
            raise  # pragma: no cover

    @staticmethod
    def _raise_from_envelope(envelope: Any) -> None:
        """Map an error envelope to a typed or generic DataPlaneError and raise."""
        typed = from_error(envelope)
        if typed is not None:
            raise typed
        # Keep the raw int: ErrorCode(code) raises ValueError for codes missing from the enum.
        code = envelope.get("code", 0) if isinstance(envelope, dict) else 0
        message = str(envelope.get("message", "")) if isinstance(envelope, dict) else ""
        raise DataPlaneError(code, message)

    @staticmethod
    def _build_ssl_ctx(
        base_url: str,
        ca_path: Optional[str],
        cert_path: Optional[str],
        key_path: Optional[str],
    ) -> Optional[ssl.SSLContext]:
        if not base_url.startswith("https://"):
            return None
        if not (ca_path and cert_path and key_path):
            raise ValueError(
                "ca_path, cert_path, and key_path are all required for https:// URLs"
            )
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        ctx.minimum_version = ssl.TLSVersion.TLSv1_3
        ctx.load_verify_locations(cafile=ca_path)
        ctx.load_cert_chain(certfile=cert_path, keyfile=key_path)
        return ctx
