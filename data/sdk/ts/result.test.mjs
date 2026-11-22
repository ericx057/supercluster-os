import { test } from "node:test";
import assert from "node:assert/strict";
import {
  ErrorCode,
  DataPlaneError,
  ResultTooLarge,
  RateLimited,
  Quarantined,
  fromError,
} from "./result.ts";

test("fromError(null) returns null", () => {
  assert.equal(fromError(null), null);
});

test("fromError(undefined) returns null", () => {
  assert.equal(fromError(undefined), null);
});

test("fromError(envelope without code) returns null", () => {
  assert.equal(fromError({}), null);
});

test("RESULT_TOO_LARGE → ResultTooLarge with continuation", () => {
  const out = fromError({
    code: ErrorCode.RESULT_TOO_LARGE,
    message: "limiter_cap_exceeded",
    continuation: "AQIDBAU",
  });
  assert.ok(out instanceof ResultTooLarge);
  assert.equal(out.code, ErrorCode.RESULT_TOO_LARGE);
  assert.equal(out.reason, "limiter_cap_exceeded");
  assert.equal(out.continuation, "AQIDBAU");
  assert.equal(out.name, "ResultTooLarge");
});

test("ResultTooLarge falls back to empty continuation when missing", () => {
  const out = fromError({ code: ErrorCode.RESULT_TOO_LARGE, message: "x" });
  assert.ok(out instanceof ResultTooLarge);
  assert.equal(out.continuation, "");
});

test("RATE_LIMITED → RateLimited with retryAfterMs", () => {
  const out = fromError({
    code: ErrorCode.RATE_LIMITED,
    message: "stream_concurrency_exceeded",
    retry_after_ms: 500,
  });
  assert.ok(out instanceof RateLimited);
  assert.equal(out.code, ErrorCode.RATE_LIMITED);
  assert.equal(out.reason, "stream_concurrency_exceeded");
  assert.equal(out.retryAfterMs, 500);
});

test("RateLimited falls back to 0 retry hint when missing", () => {
  const out = fromError({ code: ErrorCode.RATE_LIMITED });
  assert.ok(out instanceof RateLimited);
  assert.equal(out.retryAfterMs, 0);
  assert.equal(out.reason, "");
});

test("QUARANTINED → Quarantined", () => {
  const out = fromError({ code: ErrorCode.QUARANTINED, message: "policy_quarantine" });
  assert.ok(out instanceof Quarantined);
  assert.equal(out.code, ErrorCode.QUARANTINED);
  assert.equal(out.reason, "policy_quarantine");
});

test("non-Phase-13 code returns null (caller layers their own mapper)", () => {
  assert.equal(fromError({ code: ErrorCode.INVALID_QUERY }), null);
});

test("subclasses inherit from DataPlaneError and Error", () => {
  const rt = new ResultTooLarge("r", "c");
  assert.ok(rt instanceof DataPlaneError);
  assert.ok(rt instanceof Error);
  const rl = new RateLimited("r", 1);
  assert.ok(rl instanceof DataPlaneError);
  assert.ok(rl instanceof Error);
  const q = new Quarantined("r");
  assert.ok(q instanceof DataPlaneError);
  assert.ok(q instanceof Error);
});

test("Error message includes class name and reason", () => {
  assert.equal(new ResultTooLarge("r", "").message, "ResultTooLarge: r");
  assert.equal(new RateLimited("r", 0).message, "RateLimited: r");
  assert.equal(new Quarantined("r").message, "Quarantined: r");
});

test("ErrorCode integer values mirror core.ErrorCode", () => {
  assert.equal(ErrorCode.RATE_LIMITED, 2);
  assert.equal(ErrorCode.RESULT_TOO_LARGE, 6);
  assert.equal(ErrorCode.QUARANTINED, 19);
});
