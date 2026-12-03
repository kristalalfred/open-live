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

export interface ConnectClient {
  streamSet(owner: string): Promise<ConnectStreamSet | null>;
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

function errorCode(body: unknown): string | undefined {
  const code = (body as Partial<Schemas['ApiError']> | null)?.code;
  return typeof code === 'string' ? code : undefined;
}

export function createConnectClient(options: ConnectClientOptions): ConnectClient {
  const baseUrl = options.baseUrl.replace(/\/+$/, '');
  const fetchImpl = options.fetch ?? fetch;
  const timeoutMs = options.timeoutMs ?? DEFAULT_TIMEOUT_MS;

  async function get<T>(path: string, absent: (status: number, code: string | undefined) => boolean = () => false): Promise<T | null> {
    let res: Response;
    try {
      res = await fetchImpl(`${baseUrl}${path}`, {
        headers: { authorization: `Bearer ${options.token}`, accept: 'application/json' },
        signal: AbortSignal.timeout(timeoutMs),
      });
    } catch (err) {
      if (err instanceof Error && (err.name === 'TimeoutError' || err.name === 'AbortError')) {
        throw new ConnectError(`open-connect GET ${path} timed out after ${timeoutMs} ms`, 'timeout');
      }
      throw new ConnectError(`open-connect GET ${path} failed: ${err instanceof Error ? err.message : String(err)}`, 'unreachable');
    }
    let body: unknown;
    try {
      body = await res.json();
    } catch {
      body = undefined;
    }
    const code = errorCode(body);
    if (absent(res.status, code)) return null;
    if (!res.ok) {
      throw new ConnectError(`open-connect GET ${path} answered ${res.status}${code ? ` ${code}` : ''}`, 'http', res.status, code);
    }
    if (body === undefined || body === null || typeof body !== 'object') {
      throw new ConnectError(`open-connect GET ${path} returned a body that is not JSON`, 'invalid-response', res.status);
    }
    return body as T;
  }

  async function required<T>(path: string): Promise<T> {
    return (await get<T>(path)) as T;
  }

  return {
    streamSet: (owner) => get<ConnectStreamSet>(`/stream-sets/${encodeURIComponent(owner)}`, (status, code) => status === 404 && code === 'stream_set_not_found'),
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
