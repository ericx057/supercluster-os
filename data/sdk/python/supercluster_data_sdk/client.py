"""HTTP/JSON client for the data-plane gateway."""
from __future__ import annotations

import json
import ssl
import urllib.error
import urllib.request
from typing import Any, Optional
from urllib.parse import quote, urlencode, urlparse

from .result import DataPlaneError, ErrorCode, from_error

_DEFAULT_TIMEOUT_SECONDS = 30.0
_MAX_RESPONSE_BYTES = 16 << 20


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req: Any, fp: Any, code: int, msg: str, headers: Any, newurl: str) -> None:
        raise urllib.error.HTTPError(req.full_url, code, f"redirect refused: {msg}", headers, fp)


class Client:
    """Gateway client; https URLs require ca_path, cert_path and key_path (mTLS, TLS 1.3)."""

    def __init__(
        self,
        base_url: str,
        token: str,
        ca_path: Optional[str] = None,
        cert_path: Optional[str] = None,
        key_path: Optional[str] = None,
        timeout: float = _DEFAULT_TIMEOUT_SECONDS,
    ) -> None:
        if not base_url:
            raise ValueError("base_url is required")
        if not token:
            raise ValueError("token is required")
        parsed = urlparse(base_url)
        scheme = parsed.scheme.lower()
        if scheme not in ("http", "https") or not parsed.netloc:
            raise ValueError("base_url must use http:// or https:// with a host")
        self._base = base_url.rstrip("/")
        self._token = token
        self._timeout = timeout
        self._ssl_ctx = self._build_ssl_ctx(scheme, ca_path, cert_path, key_path)
        handlers: list[urllib.request.BaseHandler] = [_NoRedirectHandler()]
        if self._ssl_ctx is not None:
            handlers.append(urllib.request.HTTPSHandler(context=self._ssl_ctx))
        self._opener = urllib.request.build_opener(*handlers)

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
        encoded_id = quote(job_id, safe="")
        return self._get(f"/v1/clean_job/{encoded_id}/status?{query}")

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
            with self._opener.open(req, timeout=self._timeout) as resp:
                body = resp.read(_MAX_RESPONSE_BYTES + 1)
                if len(body) > _MAX_RESPONSE_BYTES:
                    raise DataPlaneError(
                        int(ErrorCode.RESULT_TOO_LARGE),
                        "response exceeds client size limit",
                    )
                decoded = json.loads(body)
                if resp.status in (202, 206) and isinstance(decoded, dict):
                    code = decoded.get("code")
                    if not isinstance(code, bool) and isinstance(code, int) and code != 0:
                        self._raise_from_envelope(decoded)
                return decoded
        except urllib.error.HTTPError as exc:
            raw = exc.read(_MAX_RESPONSE_BYTES + 1)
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
        raw_code = envelope.get("code") if isinstance(envelope, dict) else None
        if isinstance(raw_code, bool) or not isinstance(raw_code, int) or raw_code == 0:
            code = int(ErrorCode.INTERNAL_ERROR)
        else:
            code = raw_code
        message = str(envelope.get("message", "")) if isinstance(envelope, dict) else ""
        raise DataPlaneError(code, message)

    @staticmethod
    def _build_ssl_ctx(
        scheme: str,
        ca_path: Optional[str],
        cert_path: Optional[str],
        key_path: Optional[str],
    ) -> Optional[ssl.SSLContext]:
        if scheme != "https":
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
