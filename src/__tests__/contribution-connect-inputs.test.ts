import { describe, it, expect, vi, beforeAll, beforeEach } from 'vitest';
import type { FastifyInstance } from 'fastify';
import type { GatewayDoc, ProductionDoc, SourceDoc } from '../db/types.js';
import { CONNECT_TOKEN, CONNECT_URL, OWNER, fakeConnect, type FakeConnect } from './fixtures/open-connect.js';

const TEST_API_KEY = 'test-secret-key';
process.env['API_KEY'] = TEST_API_KEY;
process.env['CONTRIBUTION_PROVIDERS'] = 'builtin,connect';
process.env['CONNECT_URL'] = CONNECT_URL;
process.env['CONNECT_TOKEN'] = CONNECT_TOKEN;
process.env['CONNECT_STREAM_SET'] = OWNER;
process.env['CONNECT_DELIVERY_NODE'] = 'edge-1';
process.env['SRT_PASSPHRASE_KEY'] = Buffer.alloc(32, 7).toString('base64');

const sources = new Map<string, SourceDoc>();
const gateways = new Map<string, GatewayDoc>();
const onAir: Array<Pick<ProductionDoc, '_id' | 'name' | 'sources'>> = [];
let rev = 0;

const notFound = () => Object.assign(new Error('not_found'), { statusCode: 404 });

const sourcesDb = {
  get: vi.fn(async (id: string) => {
    const doc = sources.get(id);
    if (!doc) throw notFound();
    return doc;
  }),
  insert: vi.fn(async (doc: SourceDoc) => {
    const current = sources.get(doc._id);
    if (current ? current._rev !== doc._rev : doc._rev) throw Object.assign(new Error('conflict'), { statusCode: 409 });
    const stored = { ...doc, _rev: `${++rev}-x` };
    sources.set(doc._id, stored);
    return { ok: true, id: doc._id, rev: stored._rev };
  }),
  destroy: vi.fn(async (id: string) => {
    sources.delete(id);
    return { ok: true };
  }),
  find: vi.fn(async () => ({ docs: [...sources.values()] })),
  findTrusted: vi.fn(async ({ selector }: { selector: Record<string, unknown> }) => ({
    docs: [...sources.values()].filter((doc) => selector['provider'] === undefined || doc.provider === selector['provider']),
  })),
};

const gatewaysDb = {
  get: vi.fn(async (id: string) => {
    const doc = gateways.get(id);
    if (!doc) throw notFound();
    return doc;
  }),
  insert: vi.fn(),
  destroy: vi.fn(),
  find: vi.fn(async () => ({ docs: [...gateways.values()] })),
};

const prodDb = {
  get: vi.fn(),
  insert: vi.fn(),
  find: vi.fn(),
  findTrusted: vi.fn(async ({ selector }: { selector: Record<string, unknown> }) => {
    const match = (selector['sources'] as { $elemMatch?: { sourceId?: string } } | undefined)?.$elemMatch?.sourceId;
    const status = (selector['status'] as { $in?: string[] } | undefined)?.$in ?? [];
    if (!status.includes('active')) return { docs: [] };
    return { docs: onAir.filter((p) => match === undefined || p.sources.some((s) => s.sourceId === match)) };
  }),
};

vi.mock('../db/index.js', () => ({
  getDb: () => prodDb,
  getSourcesDb: () => sourcesDb,
  getGatewaysDb: () => gatewaysDb,
  getOutputsDb: () => ({ get: vi.fn(), insert: vi.fn(), find: vi.fn(), destroy: vi.fn() }),
  connectDb: vi.fn().mockResolvedValue(undefined),
  isDbReady: vi.fn().mockResolvedValue(true),
  isDbConnected: vi.fn().mockReturnValue(true),
}));

vi.mock('../ws/controller.js', () => ({
  default: async () => {},
  clearAudioState: vi.fn(),
  clearPipState: vi.fn(),
  clearFxState: vi.fn(),
}));

vi.mock('../lib/flow-generator.js', () => ({
  activateStromFlow: vi.fn(),
  deactivateStromFlow: vi.fn(),
}));

vi.mock('../lib/strom-token.js', () => ({
  getStromToken: vi.fn().mockResolvedValue('test-token'),
}));

const AUTH = { authorization: `Bearer ${TEST_API_KEY}` };

let app: FastifyInstance;
let connect: FakeConnect;

vi.stubGlobal('fetch', (input: RequestInfo | URL, init?: RequestInit) => connect.fetch(input, init));

beforeAll(async () => {
  const { buildServer } = await import('../server.js');
  app = await buildServer();
});

beforeEach(async () => {
  sources.clear();
  gateways.clear();
  onAir.length = 0;
  gateways.set('gw-1', {
    _id: 'gw-1', type: 'gateway', name: 'truck', tokenHash: 'a'.repeat(64),
    lastSeenAt: new Date().toISOString(), createdAt: 'x', updatedAt: 'x',
  });
  connect = fakeConnect();
  const { connectClient, resetConnectView, syncConnectOnce } = await import('../contribution/connect/sync.js');
  resetConnectView();
  await syncConnectOnce(connectClient(), OWNER, app.log);
  vi.clearAllMocks();
});

const addInput = (venue: string, payload: Record<string, unknown>) =>
  app.inject({ method: 'POST', url: `/api/v1/gateways/${venue}/inputs`, headers: AUTH, payload });

describe('connect venues that take inputs', () => {
  it('lists every node but the delivery node as a venue that takes inputs', async () => {
    const res = await app.inject({ method: 'GET', url: '/api/v1/gateways', headers: AUTH });
    expect(res.json().map((v: { id: string; acceptsInputs?: boolean }) => [v.id, v.acceptsInputs ?? false])).toEqual([
      ['gw-1', false],
      ['connect-venue-1', true],
    ]);
  });

  it('adds an input as a two-path stream to the delivery node and returns its source', async () => {
    const res = await addInput('connect-venue-1', { name: 'Camera Two', latency: 300 });
    expect(res.statusCode).toBe(201);
    expect(res.json()).toMatchObject({
      id: 'src-connect-camera-two.openlive',
      name: 'camera-two',
      streamType: 'srt',
      gatewayId: 'connect-venue-1',
      latency: 300,
      ingest: 'srt://192.0.2.10:20000',
    });
    expect(res.json().address).toMatch(/^srt:\/\/10\.0\.0\.5:\d+\?mode=caller$/);
    expect(connect.writes).toHaveLength(1);
    const [write] = connect.writes;
    expect(write!.ifMatch).toBe('"set-1"');
    expect(write!.body.prune).toBe(false);
    expect(write!.body.streams.map((s) => s.name)).toEqual(['cam1', 'cam2', 'uplink', 'camera-two']);
    expect(write!.body.streams[3]).toEqual({
      format_policy: 'report',
      name: 'camera-two',
      enabled: true,
      source: { srt: { node: 'venue-1' } },
      destinations: [{
        id: 'openlive',
        paths: 2,
        delivery: { mode: 'low_latency', max_latency_ms: 800 },
        srt: { node: 'edge-1', latency: 300 },
      }],
    });
  });

  it('creates the set when the owner has none yet', async () => {
    connect.streamSet = null;
    const res = await addInput('connect-venue-1', { name: 'first' });
    expect(res.statusCode).toBe(201);
    expect(connect.writes[0]).toMatchObject({ ifMatch: null, ifNoneMatch: '*' });
    expect(connect.writes[0]!.body.streams.map((s) => s.name)).toEqual(['first']);
  });

  it('picks a free stream name when the name is taken in the set or elsewhere', async () => {
    connect.rejectWrites.push({ status: 409, code: 'ownership_conflict' });
    const res = await addInput('connect-venue-1', { name: 'CAM1' });
    expect(res.statusCode).toBe(201);
    expect(connect.writes.map((w) => w.body.streams.at(-1)!.name)).toEqual(['cam1-2', 'cam1-3']);
    expect(res.json().id).toBe('src-connect-cam1-3.openlive');
  });

  it('rereads the set and retries when another writer got there first', async () => {
    connect.rejectWrites.push({ status: 412, code: 'precondition_failed' });
    const res = await addInput('connect-venue-1', { name: 'late' });
    expect(res.statusCode).toBe(201);
    expect(connect.writes).toHaveLength(2);
  });

  it('refuses venues that cannot take inputs', async () => {
    expect((await addInput('gw-1', { name: 'x' })).statusCode).toBe(409);
    expect((await addInput('connect-edge-1', { name: 'x' })).statusCode).toBe(404);
    expect((await addInput('connect-nowhere', { name: 'x' })).statusCode).toBe(404);
    expect(connect.writes).toHaveLength(0);
  });

  it('answers 502 when open-connect is unreachable', async () => {
    connect.down = true;
    const res = await addInput('connect-venue-1', { name: 'x' });
    expect(res.statusCode).toBe(502);
  });
});

describe('removing connect inputs', () => {
  it('removes the stream from the set and deletes its source', async () => {
    const res = await app.inject({ method: 'DELETE', url: '/api/v1/sources/src-connect-cam1.openlive', headers: AUTH });
    expect(res.statusCode).toBe(204);
    expect(connect.writes).toHaveLength(1);
    expect(connect.writes[0]!.body.prune).toBe(true);
    expect(connect.writes[0]!.body.streams.map((s) => s.name)).toEqual(['cam2', 'uplink']);
    expect(sources.has('src-connect-cam1.openlive')).toBe(false);
  });

  it('leaves a stream that feeds other destinations alone', async () => {
    const res = await app.inject({ method: 'DELETE', url: '/api/v1/sources/src-connect-cam2.openlive', headers: AUTH });
    expect(res.statusCode).toBe(409);
    expect(connect.writes).toHaveLength(0);
    expect(sources.has('src-connect-cam2.openlive')).toBe(true);
  });

  it('keeps an input that is on air', async () => {
    onAir.push({ _id: 'prod-1', name: 'show', sources: [{ sourceId: 'src-connect-cam1.openlive', mixerInput: 'in1' }] });
    const res = await app.inject({ method: 'DELETE', url: '/api/v1/sources/src-connect-cam1.openlive', headers: AUTH });
    expect(res.statusCode).toBe(409);
    expect(connect.writes).toHaveLength(0);
  });
});

describe('stream names for inputs', () => {
  it('follows the open-connect identifier rule', async () => {
    const { streamNameFor } = await import('../contribution/connect/model.js');
    expect(streamNameFor('  Ünïcode Cam #1 ', new Set())).toBe('unicode-cam-1');
    expect(streamNameFor('***', new Set())).toBe('feed');
    expect(streamNameFor('x'.repeat(80), new Set())).toHaveLength(63);
    expect(streamNameFor('x'.repeat(80), new Set(['x'.repeat(63)]))).toBe(`${'x'.repeat(61)}-2`);
  });
});
