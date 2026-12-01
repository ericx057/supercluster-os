import { DataPlaneError, ErrorCode, fromError } from "./result.ts";

export interface Metric {
  family: string;
  column: string;
  value: number;
  passed: boolean;
}

export interface ProfileResponse {
  metrics: Metric[];
}

export interface CleanseColumn {
  column: string;
  changed: number;
  quarantined: number;
}

export interface CleanseResult {
  tenant_id: string;
  source_id: string;
  object: string;
  sample_size: number;
  columns: CleanseColumn[];
  quarantined_rows: number;
}

export interface CleansePreviewResponse {
  result: CleanseResult;
}

export interface QualityDelta {
  family: string;
  column: string;
  before: number;
  after: number;
}

export interface JobStatus {
  id: string;
  tenant: string;
  state: string;
  mode?: string;
  chunks_total?: number;
  chunks_done?: number;
  applied?: number;
  skipped_fresh?: number;
  unchanged?: number;
  quarantined?: number;
  sealed_root?: string;
  halted: boolean;
  halt_code?: string;
  quality_delta?: QualityDelta[];
}

export interface ProfileParams {
  tenant: string;
  source: string;
  region: string;
  rulesetName: string;
  rulesetVersion: number;
}

export interface CleansePreviewParams {
  tenant: string;
  operatorId: string;
  name: string;
  version: number;
}

export interface CleanJobStatusParams {
  jobId: string;
  tenant: string;
}

export interface TlsOptions {
  ca: string | Buffer;
  cert: string | Buffer;
  key: string | Buffer;
  minVersion?: string;
}

type FetchFn = (url: string, init?: RequestInit) => Promise<Response>;

export interface ClientOptions {
  baseUrl: string;
  token: string;
  /** Defaults to global fetch; for https, pass a fetch bound to an mTLS agent. */
  fetch?: FetchFn;
  /** Not used to build a TLS agent; the client does not depend on undici. */
  tls?: TlsOptions;
}

export class Client {
  private readonly base: string;
  private readonly token: string;
  private readonly fetchFn: FetchFn;

  constructor(opts: ClientOptions) {
    if (!opts.baseUrl) {
      throw new Error("baseUrl is required");
    }
    if (!opts.token) {
      throw new Error("token is required");
    }
    let parsed: URL;
    try {
      parsed = new URL(opts.baseUrl);
    } catch {
      throw new Error("baseUrl must be a valid http:// or https:// URL");
    }
    if (parsed.protocol !== "http:" && parsed.protocol !== "https:") {
      throw new Error("baseUrl must use http:// or https://");
    }
    if (parsed.protocol === "https:" && !opts.fetch) {
      throw new Error(
        "TLS options (ca, cert, key) are required for https:// URLs — " +
        "pass a fetch bound to an mTLS undici Agent via opts.fetch"
      );
    }
    this.base = opts.baseUrl.replace(/\/+$/, "");
    this.token = opts.token;
    this.fetchFn = opts.fetch ?? (globalThis.fetch as FetchFn);
  }

  async profile(params: ProfileParams): Promise<ProfileResponse> {
    const body = {
      tenant: params.tenant,
      source: params.source,
      region: params.region,
      ruleset_name: params.rulesetName,
      ruleset_version: params.rulesetVersion,
    };
    return this.post<ProfileResponse>("/v1/profile", body);
  }

  async cleansePreview(params: CleansePreviewParams): Promise<CleansePreviewResponse> {
    const body = {
      tenant: params.tenant,
      operator_id: params.operatorId,
      name: params.name,
      version: params.version,
    };
    return this.post<CleansePreviewResponse>("/v1/cleanse_preview", body);
  }

  async cleanJobStatus(params: CleanJobStatusParams): Promise<JobStatus> {
    const query = new URLSearchParams({ tenant: params.tenant }).toString();
    return this.get<JobStatus>(`/v1/clean_job/${encodeURIComponent(params.jobId)}/status?${query}`);
  }

  private async post<T>(path: string, payload: Record<string, unknown>): Promise<T> {
    const resp = await this.fetchFn(this.base + path, {
      method: "POST",
      headers: {
        Authorization: `Bearer ${this.token}`,
        "Content-Type": "application/json",
      },
      body: JSON.stringify(payload),
    });
    return this.decode<T>(resp);
  }

  private async get<T>(path: string): Promise<T> {
    const resp = await this.fetchFn(this.base + path, {
      method: "GET",
      headers: {
        Authorization: `Bearer ${this.token}`,
      },
    });
    return this.decode<T>(resp);
  }

  private async decode<T>(resp: Response): Promise<T> {
    if (!resp.ok) {
      let body: unknown;
      try {
        body = await resp.json();
      } catch {
        throw new DataPlaneError(
          ErrorCode.INTERNAL_ERROR,
          resp.statusText || "non-JSON error response",
          "DataPlaneError"
        );
      }
      raiseFromEnvelope(body);
    }
    const decoded = await resp.json();
    if (
      (resp.status === 202 || resp.status === 206) &&
      decoded &&
      typeof decoded === "object" &&
      typeof (decoded as Record<string, unknown>).code === "number" &&
      (decoded as Record<string, unknown>).code !== 0
    ) {
      raiseFromEnvelope(decoded);
    }
    return decoded as T;
  }
}

function raiseFromEnvelope(envelope: unknown): never {
  const typed = fromError(envelope as Parameters<typeof fromError>[0]);
  if (typed !== null) {
    throw typed;
  }
  const rawCode = envelope && typeof (envelope as Record<string, unknown>).code === "number"
    ? (envelope as Record<string, unknown>).code as number
    : 0;
  const code = rawCode !== 0 ? rawCode : ErrorCode.INTERNAL_ERROR;
  const message = envelope && typeof (envelope as Record<string, unknown>).message === "string"
    ? (envelope as Record<string, unknown>).message as string
    : "";
  throw new DataPlaneError(code, message, "DataPlaneError");
}
