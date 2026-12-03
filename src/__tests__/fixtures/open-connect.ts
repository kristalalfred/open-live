import type {
  ConnectNodes,
  ConnectSocket,
  ConnectStreamSetApply,
  ConnectStatus,
  ConnectStream,
  ConnectStreamSet,
  ConnectStreamStatus,
} from '../../contribution/connect/client.js';

export const OWNER = 'studio-a';
export const CONNECT_URL = 'http://connect.test:8080';
export const CONNECT_TOKEN = 'northbound-token';

const T = '2026-12-03T09:00:00Z';

function srtStream(name: string, destinations: ConnectStream['spec']['destinations']): ConnectStream {
  return {
    generation: 1,
    owner: OWNER,
    spec: {
      format_policy: 'report',
      name,
      enabled: true,
      source: { srt: { node: 'venue-1', latency: 200 } },
      destinations,
    },
  };
}

export function streamSet(): ConnectStreamSet {
  return {
    owner: OWNER,
    streams: [
      srtStream('cam1', [
        { id: 'openlive', paths: 2, srt: { node: 'edge-1', latency: 300, passphrase: 'feed shared/passphrase' } },
      ]),
      srtStream('cam2', [
        { id: 'openlive', srt: { node: 'edge-1' } },
        { id: 'backup', srt: { node: 'edge-1' } },
      ]),
      srtStream('uplink', [
        { id: 'far-end', srt: { remote: { host: '198.51.100.5', port: 9000, network: 'internet' } } },
      ]),
    ],
  };
}

function destination(id: string, status: string, url: string | null): ConnectStreamStatus['destinations'][number] {
  return {
    id,
    status,
    nodes: ['venue-1', 'edge-1'],
    conditions: [{ type: 'redundancy_ready', status: 'true', reason: 'redundancy_ready', detail: '', last_transition_time: T }],
    endpoint: url === null ? null : { node: 'edge-1', host: '10.0.0.5', port: Number(url.split(':').pop()), url },
  };
}

function streamStatus(name: string, status: string, destinations: ConnectStreamStatus['destinations']): ConnectStreamStatus {
  return {
    format_policy: 'report',
    name,
    generation: 1,
    observed_generation: 1,
    status,
    nodes: ['venue-1', 'edge-1'],
    conditions: [],
    ingress: { node: 'venue-1', host: '192.0.2.10', port: 20000, url: 'srt://192.0.2.10:20000' },
    destinations,
  };
}

export function status(ports: { cam1?: number } = {}): ConnectStatus {
  return {
    status: 'degraded',
    summary: '3 streams',
    streams: [
      streamStatus('cam1', 'flowing', [destination('openlive', 'flowing', `srt://10.0.0.5:${ports.cam1 ?? 20001}`)]),
      streamStatus('cam2', 'degraded', [
        destination('openlive', 'degraded', 'srt://10.0.0.5:20002'),
        destination('backup', 'awaiting_input', 'srt://10.0.0.5:20003'),
      ]),
      streamStatus('uplink', 'flowing', [destination('far-end', 'flowing', 'srt://198.51.100.5:9000')]),
    ],
  };
}

export function nodes(): ConnectNodes {
  const node = (id: string, status: string): ConnectNodes[number] => ({
    node: {
      id,
      endpoint: `http://${id}:9100`,
      status,
      capabilities: { hop_profiles: [] },
      topology: { attachments: [] },
      inputs: [],
      outputs: [],
    } as unknown as ConnectNodes[number]['node'],
  });
  return [node('venue-1', 'ready'), node('edge-1', 'ready')];
}

const stats = (rate: number, lost: number, rtt?: number): NonNullable<ConnectSocket['stats']> => ({
  connections: 1,
  rate_mbps: rate,
  packets_sent_lost: lost,
  packets_retransmitted: 0,
  packets_received_lost: 0,
  packets_received_retransmitted: 0,
  packets_recovered: 0,
  ...(rtt !== undefined ? { rtt_ms: rtt } : {}),
});

export function cam1Sockets(): ConnectSocket[] {
  return [
    { node: 'venue-1', hop: 'connect-cam1-sender', role: 'sender', end: 'ingress', kind: 'srt', condition: 'flowing', stats: stats(6.2, 0) },
    {
      node: 'venue-1', hop: 'connect-cam1-sender', role: 'sender', end: 'egress', branch: 'openlive',
      destination: 'openlive', path: 1, kind: 'srt', condition: 'flowing', stats: stats(6.2, 3, 18.5),
    },
    {
      node: 'venue-1', hop: 'connect-cam1-sender', role: 'sender', end: 'egress', branch: 'openlive.2',
      destination: 'openlive', path: 2, kind: 'srt', condition: 'stalled', stats: stats(0.4, 120),
    },
    {
      node: 'edge-1', hop: 'connect-cam1-receiver-openlive', role: 'receiver', end: 'egress', branch: 'openlive',
      destination: 'openlive', path: 1, kind: 'srt', condition: 'flowing', stats: stats(6.1, 0, 2),
    },
  ];
}

export interface FakeWrite {
  ifMatch: string | null;
  ifNoneMatch: string | null;
  body: ConnectStreamSetApply;
}

export interface FakeConnect {
  fetch: typeof fetch;
  requests: Array<{ url: string; authorization: string | null }>;
  writes: FakeWrite[];
  etag: string;
  rejectWrites: Array<{ status: number; code: string }>;
  streamSet: ConnectStreamSet | null;
  status: ConnectStatus;
  nodes: ConnectNodes;
  sockets: Record<string, ConnectSocket[]>;
  down: boolean;
}

function json(body: unknown, status = 200, headers: Record<string, string> = {}): Response {
  return new Response(JSON.stringify(body), { status, headers: { 'content-type': 'application/json', ...headers } });
}

let nextPort = 21000;

function applyWrite(fake: FakeConnect, apply: ConnectStreamSetApply): void {
  const kept = apply.prune ? [] : (fake.streamSet?.streams ?? []).filter((s) => !apply.streams.some((a) => a.name === s.spec.name));
  const streams = [...kept, ...apply.streams.map((spec) => ({ generation: 1, owner: OWNER, spec: spec as ConnectStream['spec'] }))];
  fake.streamSet = { owner: OWNER, streams };
  const names = new Set(streams.map((s) => s.spec.name));
  const current = 'streams' in fake.status ? fake.status.streams : [];
  const known = new Set(current.map((s) => s.name));
  const added = streams.filter((s) => !known.has(s.spec.name)).map((s) =>
    streamStatus(s.spec.name, 'awaiting_input', s.spec.destinations.map((d) =>
      destination((d as { id: string }).id, 'awaiting_input', `srt://10.0.0.5:${nextPort++}`))),
  );
  fake.status = { status: 'converging', summary: `${names.size} streams`, streams: [...current.filter((s) => names.has(s.name)), ...added] };
  fake.etag = `"set-${Number(fake.etag.replace(/\D/g, '')) + 1}"`;
}

export function fakeConnect(): FakeConnect {
  const fake: FakeConnect = {
    requests: [],
    writes: [],
    etag: '"set-1"',
    rejectWrites: [],
    streamSet: streamSet(),
    status: status(),
    nodes: nodes(),
    sockets: { cam1: cam1Sockets() },
    down: false,
    fetch: async (input, init) => {
      const url = String(input);
      fake.requests.push({ url, authorization: new Headers(init?.headers).get('authorization') });
      if (fake.down) throw new TypeError('fetch failed');
      const path = url.slice(CONNECT_URL.length);
      if (path === `/stream-sets/${OWNER}` && init?.method === 'PUT') {
        const headers = new Headers(init.headers);
        const write: FakeWrite = {
          ifMatch: headers.get('if-match'),
          ifNoneMatch: headers.get('if-none-match'),
          body: JSON.parse(String(init.body)) as ConnectStreamSetApply,
        };
        fake.writes.push(write);
        const rejection = fake.rejectWrites.shift();
        if (rejection) return json({ code: rejection.code, message: rejection.code }, rejection.status);
        if (write.ifMatch?.startsWith('W/')) {
          return json({ code: 'invalid_request', message: 'If-Match must contain one current stream-set ETag' }, 400);
        }
        const current = fake.streamSet ? fake.etag : null;
        if (current === null ? write.ifNoneMatch !== '*' : write.ifMatch !== current) {
          return json({ code: 'precondition_failed', message: 'stale' }, 412);
        }
        applyWrite(fake, write.body);
        return json({ owner: OWNER, changed: true, streams: [], pruned: [] }, 200, { etag: fake.etag });
      }
      if (path === `/stream-sets/${OWNER}`) {
        const compressed = new Headers(init?.headers).get('accept-encoding') !== 'identity';
        return fake.streamSet
          ? json(fake.streamSet, 200, { etag: compressed ? `W/${fake.etag}` : fake.etag })
          : json({ code: 'stream_set_not_found', message: 'stream set not found' }, 404);
      }
      if (path === '/status') return json(fake.status);
      if (path === '/nodes') return json(fake.nodes);
      const metrics = /^\/streams\/([^/]+)\/metrics$/.exec(path);
      if (metrics) {
        const sockets = fake.sockets[decodeURIComponent(metrics[1]!)];
        return sockets
          ? json({ sockets })
          : json({ code: 'stream_not_ready', message: 'stream is not placed' }, 503);
      }
      return json({ code: 'route_not_found', message: 'route not found' }, 404);
    },
  };
  return fake;
}
