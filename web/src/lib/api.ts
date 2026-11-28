// Typed client for the Weave head API. Same-origin only; auth is a Bearer
// admin token stored in localStorage, seedable once via `?token=`.
//
// Backend contract (internal/api/*.go, docs/api.md):
//   GET  /api/v1/state            cluster, nodes, jobs, models, pending count
//   GET  /api/v1/pending          join requests [{id, name, fingerprint}]
//   POST /api/v1/nodes/<id>/approve|pause|resume
//   DELETE /api/v1/nodes/<id>
//   GET  /api/v1/jobs/<id>         {job, tasks}
//   POST /api/v1/jobs/<id>/cancel
//   DELETE /api/v1/models/<name>

export interface Hardware {
  os: string;
  arch: string;
  cores: number;
  mem_total: number;
}

export interface LoadInfo {
  cpu_percent: number;
  mem_free: number;
  tasks_running: number;
}

export interface LinkQuality {
  rtt_ms: number;
  mbps: number;
  path: string;
}

export interface RuntimeNode {
  id: string;
  name: string;
  class: string;
  hw: Hardware;
  path: string;
  paused: boolean;
  load: LoadInfo;
  last_seen: string;
  version: string;
  links?: Record<string, LinkQuality>;
}

export interface JobEvent {
  at: string;
  level: string;
  message: string;
}

export interface Job {
  id: string;
  name: string;
  kind: string;
  state: string;
  error?: string;
  events?: JobEvent[];
}

export interface Task {
  id: string;
  job_id: string;
  node_id: string;
  node_name?: string;
  state: string;
  output_rows?: number;
  duration_ms?: number;
  error?: string;
}

export interface JobDetail {
  job: Job;
  tasks: Task[];
}

export interface ModelNode {
  node_id: string;
  node_name: string;
}

export interface ModelProgress {
  stage: string;
  detail?: string;
  done: number;
  total: number;
  updated_at: string;
}

export interface ModelStatus {
  name: string;
  mode: string;
  state: string;
  nodes: ModelNode[];
  warnings?: string[];
  est_tps?: number;
  progress?: ModelProgress;
}

export interface PendingNode {
  id: string;
  name: string;
  fingerprint: string;
}

export interface ClusterInfo {
  id: string;
  name: string;
}

export interface StateResp {
  cluster: ClusterInfo;
  self: string;
  leader: string;
  is_leader: boolean;
  nodes: RuntimeNode[];
  jobs: Job[];
  models: ModelStatus[];
  pending: number;
  now: number;
}

const TOKEN_KEY = 'weave_tok';

export function getToken(): string {
  try {
    return localStorage.getItem(TOKEN_KEY) ?? '';
  } catch {
    return '';
  }
}

export function setToken(t: string): void {
  try {
    localStorage.setItem(TOKEN_KEY, t);
  } catch {
    // storage unavailable (private mode): token just won't persist
  }
}

// Seed the stored token from `?token=` on first load only; an explicitly
// saved token always wins over the URL.
export function seedTokenFromURL(): void {
  const q = new URLSearchParams(window.location.search).get('token');
  if (q && !getToken()) setToken(q);
}

export class ApiError extends Error {
  status: number;
  constructor(status: number, message: string) {
    super(message);
    this.status = status;
  }
}

export async function api<T>(path: string, opts: RequestInit = {}): Promise<T> {
  const headers = new Headers(opts.headers);
  headers.set('Authorization', 'Bearer ' + getToken());
  let res: Response;
  try {
    res = await fetch(path, { ...opts, headers });
  } catch {
    throw new ApiError(0, 'Head unreachable — is `weave serve` running on this host? Check the address and retry.');
  }
  if (res.status === 401) {
    throw new ApiError(
      401,
      'Rejected (401) — paste the head admin_token (head ~/.weave/config.json), not the join token. (`weave token --admin` on the head prints it.)',
    );
  }
  let body: unknown = null;
  try {
    body = await res.json();
  } catch {
    // non-JSON body; fall through to the status check below
  }
  if (!res.ok) {
    const msg =
      body && typeof body === 'object' && 'error' in body && typeof body.error === 'string'
        ? body.error
        : `Request failed (${res.status}) — check the head log and retry.`;
    throw new ApiError(res.status, msg);
  }
  return body as T;
}

export function shortId(s: string | undefined): string {
  const v = String(s ?? '');
  return v.length > 12 ? v.slice(0, 12) : v;
}

export function formatBytes(b: number): string {
  const n = Number(b) || 0;
  if (n >= 1e9) return (n / 1e9).toFixed(1) + ' GB';
  return Math.round(n / 1e6) + ' MB';
}
