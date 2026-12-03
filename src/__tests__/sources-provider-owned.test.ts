import { describe, it, expect, vi, beforeAll, beforeEach } from 'vitest';
import type { FastifyInstance } from 'fastify';
import type { SourceDoc } from '../db/types.js';
import type { ContributionProvider } from '../contribution/index.js';

const TEST_API_KEY = 'test-secret-key';
process.env['API_KEY'] = TEST_API_KEY;

const sourcesStore = new Map<string, SourceDoc>();

const sourcesDb = {
  get: vi.fn(async (id: string) => {
    const doc = sourcesStore.get(id);
    if (!doc) throw Object.assign(new Error('not_found'), { statusCode: 404 });
    return doc;
  }),
  insert: vi.fn(async (doc: SourceDoc) => {
    sourcesStore.set(doc._id, { ...doc, _rev: '2-x' });
    return { ok: true, id: doc._id, rev: '2-x' };
  }),
  destroy: vi.fn(async (id: string) => {
    sourcesStore.delete(id);
    return { ok: true };
  }),
  find: vi.fn(async () => ({ docs: Array.from(sourcesStore.values()) })),
  findTrusted: vi.fn(async () => ({ docs: [] })),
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
  getGatewaysDb: () => ({ get: vi.fn(), insert: vi.fn(), find: vi.fn(), destroy: vi.fn() }),
  getOutputsDb: () => ({ get: vi.fn(), insert: vi.fn(), find: vi.fn(), destroy: vi.fn() }),
  connectDb: vi.fn().mockResolvedValue(undefined),
  isDbReady: vi.fn().mockResolvedValue(true),
  isDbConnected: vi.fn().mockReturnValue(true),
}));

const providerOwning: ContributionProvider = {
  id: 'external',
  feeds: async () => [],
  ownerOf: (source) => (source._id.startsWith('src-ext-') ? 'provider' : 'operator'),
  stromAddress: (source) => source.address,
  feedHealth: async () => [],
  venues: async () => [],
  venue: async () => null,
};

vi.mock('../contribution/index.js', async (importOriginal) => ({
  ...(await importOriginal<typeof import('../contribution/index.js')>()),
  contributionProvider: () => providerOwning,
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

beforeAll(async () => {
  const { buildServer } = await import('../server.js');
  app = await buildServer();
});

beforeEach(() => {
  sourcesStore.clear();
  vi.clearAllMocks();
  for (const id of ['src-ext-cam', 'src-local']) {
    sourcesStore.set(id, {
      _id: id, _rev: '1-x', type: 'source', name: id, address: 'https://example.com/page', streamType: 'html',
      status: 'active', auth: { mode: 'header', header: { name: 'X-Key' } }, createdAt: 'x', updatedAt: 'x',
    });
  }
});

describe('sources owned by the contribution provider', () => {
  it('refuses PATCH, auth rotation and DELETE without writing', async () => {
    const requests = [
      { method: 'PATCH' as const, url: '/api/v1/sources/src-ext-cam', payload: { name: 'renamed' } },
      { method: 'POST' as const, url: '/api/v1/sources/src-ext-cam/auth/rotate', payload: { value: 'secret' } },
      { method: 'DELETE' as const, url: '/api/v1/sources/src-ext-cam' },
    ];
    for (const request of requests) {
      const res = await app.inject({ ...request, headers: AUTH });
      expect(res.statusCode).toBe(409);
      expect(res.json().error).toBe('Source is managed by the external contribution provider');
    }
    expect(sourcesDb.insert).not.toHaveBeenCalled();
    expect(sourcesDb.destroy).not.toHaveBeenCalled();
  });

  it('still reads them and leaves operator-owned sources writable', async () => {
    expect((await app.inject({ method: 'GET', url: '/api/v1/sources/src-ext-cam', headers: AUTH })).statusCode).toBe(200);
    const res = await app.inject({ method: 'PATCH', url: '/api/v1/sources/src-local', headers: AUTH, payload: { name: 'renamed' } });
    expect(res.statusCode).toBe(200);
    expect(sourcesStore.get('src-local')!.name).toBe('renamed');
  });
});
