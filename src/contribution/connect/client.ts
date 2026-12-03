import type { components } from './northbound.js';

type Schemas = components['schemas'];

export type ConnectStreamSet = Schemas['StreamSetResource'];
export type ConnectStream = ConnectStreamSet['streams'][number];
export type ConnectStatus = Schemas['StatusResponse'];
export type ConnectStreamStatus = Extract<ConnectStatus, { streams: unknown }>['streams'][number];
export type ConnectNodes = Schemas['NodeList'];
export type ConnectNode = ConnectNodes[number];
export type ConnectSocket = Schemas['StreamMetrics']['sockets'][number];

export type ConnectErrorKind = 'unreachable' | 'timeout' | 'http' | 'invalid-response';

export class ConnectError extends Error {
  constructor(
    message: string,
    readonly kind: ConnectErrorKind,
    readonly status?: number,
    readonly code?: string,
  ) {
    super(message);
    this.name = 'ConnectError';
  }
}

export type ConnectStreamSpec = Schemas['StreamSetApply']['streams'][number];
export type ConnectStreamSetApply = Schemas['StreamSetApply'];
export type ConnectStreamSetApplyResult = Schemas['StreamSetAccepted'];

export interface VersionedStreamSet {
  set: ConnectStreamSet | null;
  etag: string | null;
}

export interface ConnectClient {
  streamSet(owner: string): Promise<ConnectStreamSet | null>;
  versionedStreamSet(owner: string): Promise<VersionedStreamSet>;
  applyStreamSet(owner: string, apply: ConnectStreamSetApply, etag: string | null): Promise<ConnectStreamSetApplyResult>;
  status(): Promise<ConnectStatus>;
  nodes(): Promise<ConnectNodes>;
  streamSockets(name: string): Promise<ConnectSocket[] | null>;
}

export interface ConnectClientOptions {
  baseUrl: string;
  token: string;
  timeoutMs?: number;
  fetch?: typeof fetch;
}

const DEFAULT_TIMEOUT_MS = 5000;

function streamSetPath(owner: string): string {
  return `/stream-sets/${encodeURIComponent(owner)}`;
}

function streamSetAbsent(status: number, code: string | undefined): boolean {
  return status === 404 && code === 'stream_set_not_found';
}

function errorCode(body: unknown): string | undefined {
  const code = (body as Partial<Schemas['ApiError']> | null)?.code;
  return typeof code === 'string' ? code : undefined;
}

export function createConnectClient(options: ConnectClientOptions): ConnectClient {
  const baseUrl = options.baseUrl.replace(/\/+$/, '');
  const fetchImpl = options.fetch ?? fetch;
  const timeoutMs = options.timeoutMs ?? DEFAULT_TIMEOUT_MS;

  interface Sent<T> {
    body: T | null;
    etag: string | null;
  }

  interface SendOptions {
    body?: unknown;
    headers?: Record<string, string>;
    absent?: (status: number, code: string | undefined) => boolean;
  }

  async function send<T>(method: 'GET' | 'PUT', path: string, sendOptions: SendOptions = {}): Promise<Sent<T>> {
    let res: Response;
    try {
      res = await fetchImpl(`${baseUrl}${path}`, {
        method,
        headers: {
          authorization: `Bearer ${options.token}`,
          accept: 'application/json',
          ...(sendOptions.body !== undefined ? { 'content-type': 'application/json' } : {}),
          ...sendOptions.headers,
        },
        ...(sendOptions.body !== undefined ? { body: JSON.stringify(sendOptions.body) } : {}),
        signal: AbortSignal.timeout(timeoutMs),
      });
    } catch (err) {
      if (err instanceof Error && (err.name === 'TimeoutError' || err.name === 'AbortError')) {
        throw new ConnectError(`open-connect ${method} ${path} timed out after ${timeoutMs} ms`, 'timeout');
      }
      throw new ConnectError(`open-connect ${method} ${path} failed: ${err instanceof Error ? err.message : String(err)}`, 'unreachable');
    }
    let body: unknown;
    try {
      body = await res.json();
    } catch {
      body = undefined;
    }
    const code = errorCode(body);
    if (sendOptions.absent?.(res.status, code)) return { body: null, etag: null };
    if (!res.ok) {
      throw new ConnectError(`open-connect ${method} ${path} answered ${res.status}${code ? ` ${code}` : ''}`, 'http', res.status, code);
    }
    if (body === undefined || body === null || typeof body !== 'object') {
      throw new ConnectError(`open-connect ${method} ${path} returned a body that is not JSON`, 'invalid-response', res.status);
    }
    return { body: body as T, etag: res.headers.get('etag') };
  }

  async function get<T>(path: string, absent?: SendOptions['absent']): Promise<T | null> {
    return (await send<T>('GET', path, absent ? { absent } : {})).body;
  }

  async function required<T>(path: string): Promise<T> {
    return (await get<T>(path)) as T;
  }

  return {
    streamSet: (owner) => get<ConnectStreamSet>(streamSetPath(owner), streamSetAbsent),
    async versionedStreamSet(owner) {
      const { body, etag } = await send<ConnectStreamSet>('GET', streamSetPath(owner), {
        absent: streamSetAbsent,
        // Claude: a compressing proxy weakens the ETag, and open-connect refuses a weak If-Match.
        headers: { 'accept-encoding': 'identity' },
      });
      return { set: body, etag: body ? etag : null };
    },
    async applyStreamSet(owner, apply, etag) {
      const { body } = await send<ConnectStreamSetApplyResult>('PUT', streamSetPath(owner), {
        body: apply,
        headers: etag === null ? { 'if-none-match': '*' } : { 'if-match': etag },
      });
      return body as ConnectStreamSetApplyResult;
    },
    status: () => required<ConnectStatus>('/status'),
    async nodes() {
      const nodes = await required<ConnectNodes>('/nodes');
      if (!Array.isArray(nodes)) throw new ConnectError('open-connect GET /nodes returned a non-array body', 'invalid-response');
      return nodes;
    },
    async streamSockets(name) {
      const metrics = await get<Schemas['StreamMetrics']>(`/streams/${encodeURIComponent(name)}/metrics`, (status) => status === 404 || status === 503);
      return metrics && Array.isArray(metrics.sockets) ? metrics.sockets : null;
    },
  };
}
