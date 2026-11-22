/** Mirrors core.ErrorCode exactly; renumbering is wire-breaking. */
export const ErrorCode = {
  OK: 0,
  PERMISSION_DENIED: 1,
  RATE_LIMITED: 2,
  INVALID_QUERY: 3,
  SOURCE_UNAVAILABLE: 4,
  QUERY_TIMEOUT: 5,
  RESULT_TOO_LARGE: 6,
  QUERY_TOO_EXPENSIVE: 7,
  SCHEMA_NOT_FOUND: 8,
  POLICY_TIMEOUT: 9,
  APPROVAL_REQUIRED: 10,
  APPROVAL_REJECTED: 11,
  APPROVAL_TIMEOUT: 12,
  LLM_QUERY_DENIED: 13,
  SCHEMA_OBJECT_GONE: 14,
  STREAM_ABANDONED: 15,
  STREAM_BACKPRESSURE: 16,
  ADAPTER_BUDGET_EXCEEDED: 17,
  SAGA_COMPENSATED: 18,
  QUARANTINED: 19,
  FEATURE_DISABLED: 20,
  INTERNAL_ERROR: 99,
} as const;

export type ErrorCodeValue = (typeof ErrorCode)[keyof typeof ErrorCode];

export interface ErrorEnvelope {
  code: number;
  message?: string;
  retry_after_ms?: number;
  continuation?: string;
}

export class DataPlaneError extends Error {
  readonly code: number;
  readonly reason: string;

  constructor(code: number, reason: string, name: string) {
    super(`${name}: ${reason}`);
    this.name = name;
    this.code = code;
    this.reason = reason;
  }
}

/** continuation is the cursor to resume reading. */
export class ResultTooLarge extends DataPlaneError {
  readonly continuation: string;

  constructor(reason: string, continuation: string) {
    super(ErrorCode.RESULT_TOO_LARGE, reason, "ResultTooLarge");
    this.continuation = continuation;
  }
}

/** retryAfterMs of 0 means no hint. */
export class RateLimited extends DataPlaneError {
  readonly retryAfterMs: number;

  constructor(reason: string, retryAfterMs: number) {
    super(ErrorCode.RATE_LIMITED, reason, "RateLimited");
    this.retryAfterMs = retryAfterMs;
  }
}

export class Quarantined extends DataPlaneError {
  constructor(reason: string) {
    super(ErrorCode.QUARANTINED, reason, "Quarantined");
  }
}

/** Maps an ErrorEnvelope to a typed error, or null when unmapped. */
export function fromError(envelope: ErrorEnvelope | null | undefined): DataPlaneError | null {
  if (!envelope || typeof envelope.code !== "number") {
    return null;
  }
  const message = envelope.message ?? "";
  switch (envelope.code) {
    case ErrorCode.RESULT_TOO_LARGE:
      return new ResultTooLarge(message, envelope.continuation ?? "");
    case ErrorCode.RATE_LIMITED:
      return new RateLimited(message, envelope.retry_after_ms ?? 0);
    case ErrorCode.QUARANTINED:
      return new Quarantined(message);
  }
  return null;
}
