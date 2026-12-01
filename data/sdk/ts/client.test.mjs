import { test } from "node:test";
import assert from "node:assert/strict";
import { Client } from "./client.ts";
import { DataPlaneError, ErrorCode, ResultTooLarge, RateLimited, Quarantined } from "./result.ts";

function stubFetch(status, body) {
  return async (_url, _init) => {
    const json = JSON.stringify(body);
    return {
      ok: status >= 200 && status < 300,
      status,
      async json() { return body; },
      async text() { return json; },
    };
  };
}

test("cleanJobStatus: code=40 (unknown/halted) → rejects with generic DataPlaneError", async () => {
  const fetch = stubFetch(400, { code: 40, message: "halted" });
  const c = new Client({ baseUrl: "http://stub", token: "t", fetch });
  await assert.rejects(
    () => c.cleanJobStatus({ jobId: "j1", tenant: "acme" }),
    (err) => {
      assert.ok(err instanceof DataPlaneError, `expected DataPlaneError, got ${err?.constructor?.name}`);
      assert.equal(err.code, 40);
      assert.ok(err.reason.includes("halted"), `reason should contain "halted", got "${err.reason}"`);
      return true;
    }
  );
});

test("cleanJobStatus: code=6 (RESULT_TOO_LARGE) → rejects with ResultTooLarge", async () => {
  const fetch = stubFetch(400, { code: 6, message: "too big" });
  const c = new Client({ baseUrl: "http://stub", token: "t", fetch });
  await assert.rejects(
    () => c.cleanJobStatus({ jobId: "j1", tenant: "acme" }),
    (err) => {
      assert.ok(err instanceof ResultTooLarge);
      return true;
    }
  );
});

test("cleanJobStatus: code=2 (RATE_LIMITED) → rejects with RateLimited", async () => {
  const fetch = stubFetch(429, { code: 2, message: "slow down", retry_after_ms: 1000 });
  const c = new Client({ baseUrl: "http://stub", token: "t", fetch });
  await assert.rejects(
    () => c.cleanJobStatus({ jobId: "j1", tenant: "acme" }),
    (err) => {
      assert.ok(err instanceof RateLimited);
      assert.equal(err.retryAfterMs, 1000);
      return true;
    }
  );
});

test("cleanJobStatus: code=19 (QUARANTINED) → rejects with Quarantined", async () => {
  const fetch = stubFetch(400, { code: 19, message: "policy_quarantine" });
  const c = new Client({ baseUrl: "http://stub", token: "t", fetch });
  await assert.rejects(
    () => c.cleanJobStatus({ jobId: "j1", tenant: "acme" }),
    (err) => {
      assert.ok(err instanceof Quarantined);
      return true;
    }
  );
});

test("cleanJobStatus: any non-2xx always rejects", async () => {
  const fetch = stubFetch(500, { code: 99, message: "internal" });
  const c = new Client({ baseUrl: "http://stub", token: "t", fetch });
  await assert.rejects(
    () => c.cleanJobStatus({ jobId: "j2", tenant: "t" }),
    DataPlaneError
  );
});

const HAPPY_STATUS = {
  id: "job-abc",
  tenant: "acme",
  state: "done",
  mode: "apply",
  chunks_total: 10,
  chunks_done: 10,
  applied: 99,
  halted: false,
};

test("cleanJobStatus: happy path resolves with job DTO", async () => {
  const fetch = stubFetch(200, HAPPY_STATUS);
  const c = new Client({ baseUrl: "http://stub", token: "t", fetch });
  const result = await c.cleanJobStatus({ jobId: "job-abc", tenant: "acme" });
  assert.equal(result.id, "job-abc");
  assert.equal(result.state, "done");
  assert.equal(result.chunks_total, 10);
  assert.equal(result.halted, false);
});

test("cleanJobStatus: missing optional fields handled gracefully", async () => {
  const minimal = { id: "j3", tenant: "t", state: "running", halted: false };
  const fetch = stubFetch(200, minimal);
  const c = new Client({ baseUrl: "http://stub", token: "t", fetch });
  const result = await c.cleanJobStatus({ jobId: "j3", tenant: "t" });
  assert.equal(result.id, "j3");
  assert.equal(result.sealed_root, undefined);
});

test("cleanJobStatus: bearer token is sent in Authorization header", async () => {
  let capturedAuth = "";
  const capturingFetch = async (_url, init) => {
    capturedAuth = (init?.headers ?? {})["Authorization"] ?? "";
    return {
      ok: true, status: 200,
      async json() { return HAPPY_STATUS; },
      async text() { return JSON.stringify(HAPPY_STATUS); },
    };
  };
  const c = new Client({ baseUrl: "http://stub", token: "my-secret-token", fetch: capturingFetch });
  await c.cleanJobStatus({ jobId: "j1", tenant: "t" });
  assert.equal(capturedAuth, "Bearer my-secret-token");
});

test("cleanJobStatus: GET request URL includes job id and tenant query param", async () => {
  let capturedUrl = "";
  const capturingFetch = async (url, _init) => {
    capturedUrl = String(url);
    return {
      ok: true, status: 200,
      async json() { return HAPPY_STATUS; },
      async text() { return JSON.stringify(HAPPY_STATUS); },
    };
  };
  const c = new Client({ baseUrl: "http://stub", token: "t", fetch: capturingFetch });
  await c.cleanJobStatus({ jobId: "job-xyz", tenant: "acme" });
  assert.ok(capturedUrl.includes("/v1/clean_job/job-xyz/status"), `URL: ${capturedUrl}`);
  assert.ok(capturedUrl.includes("tenant=acme"), `URL: ${capturedUrl}`);
});

const HAPPY_PROFILE = {
  metrics: [{ family: "nulls", column: "email", value: 0.02, passed: true }],
};

test("profile: happy path resolves with metrics array", async () => {
  const fetch = stubFetch(200, HAPPY_PROFILE);
  const c = new Client({ baseUrl: "http://stub", token: "t", fetch });
  const result = await c.profile({
    tenant: "t", source: "s", region: "us-east-1",
    rulesetName: "default", rulesetVersion: 1,
  });
  assert.ok(Array.isArray(result.metrics));
  assert.equal(result.metrics[0].column, "email");
  assert.equal(result.metrics[0].passed, true);
});

test("profile: error response rejects with DataPlaneError", async () => {
  const fetch = stubFetch(403, { code: 1, message: "denied" });
  const c = new Client({ baseUrl: "http://stub", token: "t", fetch });
  await assert.rejects(
    () => c.profile({ tenant: "t", source: "s", region: "r", rulesetName: "n", rulesetVersion: 1 }),
    (err) => {
      assert.ok(err instanceof DataPlaneError);
      assert.equal(err.code, 1);
      return true;
    }
  );
});

const HAPPY_PREVIEW = {
  result: {
    tenant_id: "acme",
    source_id: "src-1",
    object: "users",
    sample_size: 100,
    columns: [{ column: "email", changed: 3, quarantined: 1 }],
    quarantined_rows: 1,
  },
};

test("cleansePreview: happy path resolves with preview result", async () => {
  const fetch = stubFetch(200, HAPPY_PREVIEW);
  const c = new Client({ baseUrl: "http://stub", token: "t", fetch });
  const result = await c.cleansePreview({
    tenant: "acme", operatorId: "op-1", name: "clean-v1", version: 2,
  });
  assert.equal(result.result.tenant_id, "acme");
  assert.equal(result.result.sample_size, 100);
  assert.equal(result.result.columns[0].column, "email");
});

test("cleansePreview: error response rejects with typed error", async () => {
  const fetch = stubFetch(400, { code: 19, message: "quarantined" });
  const c = new Client({ baseUrl: "http://stub", token: "t", fetch });
  await assert.rejects(
    () => c.cleansePreview({ tenant: "t", operatorId: "op", name: "n", version: 1 }),
    Quarantined
  );
});

test("cleanJobStatus: non-JSON error body (e.g. 502 HTML page) → DataPlaneError with INTERNAL_ERROR, not SyntaxError", async () => {
  const garbledFetch = async (_url, _init) => {
    return {
      ok: false,
      status: 502,
      statusText: "Bad Gateway",
      async json() { throw new SyntaxError("Unexpected token '<'"); },
      async text() { return "<html>502 Bad Gateway</html>"; },
    };
  };
  const c = new Client({ baseUrl: "http://stub", token: "t", fetch: garbledFetch });
  await assert.rejects(
    () => c.cleanJobStatus({ jobId: "j1", tenant: "acme" }),
    (err) => {
      assert.ok(
        err instanceof DataPlaneError,
        `expected DataPlaneError, got ${err?.constructor?.name}: ${err}`
      );
      assert.equal(
        err.code,
        ErrorCode.INTERNAL_ERROR,
        `expected code ${ErrorCode.INTERNAL_ERROR} (INTERNAL_ERROR), got ${err.code}`
      );
      assert.ok(
        !(err instanceof SyntaxError),
        "must not propagate raw SyntaxError"
      );
      return true;
    }
  );
});

test("cleanJobStatus: URL-encodes jobId to prevent path traversal", async () => {
  let capturedUrl = "";
  const fetch = async (url) => {
    capturedUrl = url;
    return { ok: true, status: 200, async json() { return HAPPY_STATUS; } };
  };
  const c = new Client({ baseUrl: "http://stub///", token: "t", fetch });
  await c.cleanJobStatus({ jobId: "../../v1/catalog?tenant=evil#", tenant: "acme" });
  assert.ok(capturedUrl.startsWith("http://stub/v1/clean_job/"));
  assert.ok(!capturedUrl.includes("../"));
  assert.ok(capturedUrl.includes("%2F"));
});

test("Client constructor: HTTPS requires opts.fetch even with opts.tls, and rejects non-HTTP schemes", () => {
  assert.throws(() => new Client({
    baseUrl: "HTTPS://gateway.example.com",
    token: "t",
    tls: { ca: "a", cert: "b", key: "c" },
  }));
  assert.throws(() => new Client({
    baseUrl: "file:///etc/passwd",
    token: "t",
    fetch: stubFetch(200, {}),
  }));
});

test("cleanJobStatus: HTTP 202 error envelope rejects with DataPlaneError", async () => {
  const fetch = stubFetch(202, { code: 10, message: "approval required" });
  const c = new Client({ baseUrl: "http://stub", token: "t", fetch });
  await assert.rejects(
    () => c.cleanJobStatus({ jobId: "j1", tenant: "acme" }),
    (err) => err instanceof DataPlaneError && err.code === ErrorCode.APPROVAL_REQUIRED
  );
});
