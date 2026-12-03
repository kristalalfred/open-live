import { describe, it, expect, vi, beforeAll, beforeEach } from 'vitest';
import type { FastifyInstance } from 'fastify';
import type { GatewayDoc, SourceDoc } from '../db/types.js';
import { CONNECT_TOKEN, CONNECT_URL, OWNER, fakeConnect } from './fixtures/open-connect.js';

const TEST_API_KEY = 'test-secret-key';
process.env['API_KEY'] = TEST_API_KEY;
process.env['CONTRIBUTION_PROVIDERS'] = 'builtin,connect';
process.env['CONNECT_URL'] = CONNECT_URL;
process.env['CONNECT_TOKEN'] = CONNECT_TOKEN;
process.env['CONNECT_STREAM_SET'] = OWNER;

const sources = new Map<string, SourceDoc>();
const gateways = new Map<string, GatewayDoc>();

const notFound = () => Object.assign(new Error('not_found'), { statusCode: 404 });

const sourcesDb = {
  get: vi.fn(async (id: string) => {
    const doc = sources.get(id);
    if (!doc) throw notFound();
    return doc;
  }),
  insert: vi.fn(async (doc: SourceDoc) => {
    sources.set(doc._id, { ...doc, _rev: '2-x' });
    return { ok: true, id: doc._id, rev: '2-x' };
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
  findTrusted: vi.fn(async () => ({ docs: [] })),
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
const CAM1 = 'src-connect-cam1.openlive';

let app: FastifyInstance;

beforeAll(async () => {
  const { buildServer } = await import('../server.js');
  app = await buildServer();
});

beforeEach(async () => {
  sources.clear();
  gateways.clear();
  gateways.set('gw-1', {
    _id: 'gw-1', type: 'gateway', name: 'truck', tokenHash: 'a'.repeat(64),
    lastSeenAt: new Date().toISOString(), createdAt: 'x', updatedAt: 'x',
  });
  const { createConnectClient } = await import('../contribution/connect/client.js');
  const { syncConnectOnce } = await import('../contribution/connect/sync.js');
  await syncConnectOnce(createConnectClient({ baseUrl: CONNECT_URL, token: CONNECT_TOKEN, fetch: fakeConnect().fetch }), OWNER, app.log);
  vi.clearAllMocks();
});

describe('gateways API with builtin and connect enabled', () => {
  it('lists gateways and connect venues together', async () => {
    const res = await app.inject({ method: 'GET', url: '/api/v1/gateways', headers: AUTH });
    expect(res.statusCode).toBe(200);
    expect(res.json().map((v: { id: string; health: string }) => [v.id, v.health])).toEqual([
      ['gw-1', 'healthy'],
      ['connect-venue-1', 'healthy'],
    ]);
  });

  it('serves a connect venue by id', async () => {
    const res = await app.inject({ method: 'GET', url: '/api/v1/gateways/connect-venue-1', headers: AUTH });
    expect(res.statusCode).toBe(200);
    expect(res.json()).toMatchObject({ id: 'connect-venue-1', name: 'venue-1' });
    expect(res.json().inputs).toHaveLength(4);
  });

  it('answers 404 to gateway management on a connect venue id', async () => {
    const rotate = await app.inject({ method: 'POST', url: '/api/v1/gateways/connect-venue-1/rotate-token', headers: AUTH });
    const forget = await app.inject({ method: 'DELETE', url: '/api/v1/gateways/connect-venue-1', headers: AUTH });
    expect([rotate.statusCode, forget.statusCode]).toEqual([404, 404]);
    expect(rotate.json().error).toBe('Gateway not found');
  });
});

describe('sources API on connect feeds', () => {
  it('refuses PATCH, auth rotation and DELETE without writing', async () => {
    const requests = [
      { method: 'PATCH' as const, url: `/api/v1/sources/${CAM1}`, payload: { name: 'renamed' } },
      { method: 'POST' as const, url: `/api/v1/sources/${CAM1}/auth/rotate`, payload: { value: 'secret' } },
      { method: 'DELETE' as const, url: `/api/v1/sources/${CAM1}` },
    ];
    for (const request of requests) {
      const res = await app.inject({ ...request, headers: AUTH });
      expect(res.statusCode).toBe(409);
      expect(res.json().error).toBe('Source is managed by the connect contribution provider');
    }
    expect(sourcesDb.insert).not.toHaveBeenCalled();
    expect(sourcesDb.destroy).not.toHaveBeenCalled();
  });

  it('lists them with a masked caller address and no dial-in hint or provider bookkeeping', async () => {
    const res = await app.inject({ method: 'GET', url: `/api/v1/sources/${CAM1}`, headers: AUTH });
    expect(res.statusCode).toBe(200);
    const body = res.json();
    expect(body).toMatchObject({ id: CAM1, name: 'cam1', streamType: 'srt', gatewayId: 'connect-venue-1' });
    expect(body.address).toBe('srt://10.0.0.5:20001?mode=caller&passphrase=***');
    expect(body).not.toHaveProperty('connect');
    expect(body).not.toHaveProperty('provider');
    expect(body).not.toHaveProperty('providerRef');
  });

  it('keeps operator sources writable', async () => {
    sources.set('src-op', {
      _id: 'src-op', _rev: '1-x', type: 'source', name: 'local', address: 'https://example.com/page', streamType: 'html',
      status: 'active', createdAt: 'x', updatedAt: 'x',
    });
    const res = await app.inject({ method: 'PATCH', url: '/api/v1/sources/src-op', headers: AUTH, payload: { name: 'renamed' } });
    expect(res.statusCode).toBe(200);
    expect(sources.get('src-op')!.name).toBe('renamed');
  });
});
