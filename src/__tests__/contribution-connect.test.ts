import { describe, it, expect, vi, beforeEach } from 'vitest';
import type { FastifyBaseLogger } from 'fastify';
import type { ProductionDoc, SourceDoc } from '../db/types.js';
import { CONNECT_TOKEN, CONNECT_URL, OWNER, fakeConnect, status, type FakeConnect } from './fixtures/open-connect.js';

process.env['CONTRIBUTION_PROVIDERS'] = 'builtin,connect';
process.env['CONNECT_URL'] = CONNECT_URL;
process.env['CONNECT_TOKEN'] = CONNECT_TOKEN;
process.env['CONNECT_STREAM_SET'] = OWNER;
process.env['SRT_PASSPHRASE_KEY'] = Buffer.alloc(32, 7).toString('base64');

const sources = new Map<string, SourceDoc>();
const productions: Array<Pick<ProductionDoc, '_id' | 'status' | 'sources'>> = [];
let rev = 0;

const sourcesDb = {
  insert: vi.fn(async (doc: SourceDoc) => {
    const current = sources.get(doc._id);
    if (current && current._rev !== doc._rev) throw Object.assign(new Error('conflict'), { statusCode: 409 });
    if (!current && doc._rev) throw Object.assign(new Error('conflict'), { statusCode: 409 });
    const stored = { ...doc, _rev: `${++rev}-x` };
    sources.set(doc._id, stored);
    return { ok: true, id: doc._id, rev: stored._rev };
  }),
  destroy: vi.fn(async (id: string) => {
    sources.delete(id);
    return { ok: true };
  }),
  findTrusted: vi.fn(async ({ selector }: { selector: Record<string, unknown> }) => ({
    docs: [...sources.values()].filter((doc) => doc.provider === selector['provider']),
  })),
};

const prodDb = {
  findTrusted: vi.fn(async () => ({
    docs: productions.filter((p) => p.status === 'active' || p.status === 'activating').map((p) => ({ sources: p.sources })),
  })),
};

vi.mock('../db/index.js', () => ({
  getSourcesDb: () => sourcesDb,
  getDb: () => prodDb,
  getGatewaysDb: () => ({ find: vi.fn(async () => ({ docs: [] })), get: vi.fn() }),
  isDbConnected: () => true,
}));

const { createConnectClient, ConnectError } = await import('../contribution/connect/client.js');
const { syncConnectOnce, resetConnectView } = await import('../contribution/connect/sync.js');
const { contributionProviders, contributionFeedHealth, contributionVenues, providerFor } = await import('../contribution/index.js');
const { decryptAddressPassphrase } = await import('../lib/srt-passphrase-crypto.js');

const log = { warn: vi.fn(), info: vi.fn(), debug: vi.fn(), error: vi.fn() } as unknown as FastifyBaseLogger;

let connect: FakeConnect;
const sync = () => syncConnectOnce(createConnectClient({ baseUrl: CONNECT_URL, token: CONNECT_TOKEN, fetch: connect.fetch }), OWNER, log);

const CAM1 = 'src-connect-cam1.openlive';
const CAM2 = 'src-connect-cam2.openlive';
const CAM2_BACKUP = 'src-connect-cam2.backup';
const CAM1_ADDRESS = 'srt://10.0.0.5:20001?mode=caller&passphrase=feed%20shared%2Fpassphrase';

beforeEach(() => {
  sources.clear();
  productions.length = 0;
  resetConnectView();
  vi.clearAllMocks();
  connect = fakeConnect();
});

describe('open-connect client', () => {
  const client = (fetchImpl: typeof fetch, timeoutMs?: number) =>
    createConnectClient({ baseUrl: `${CONNECT_URL}/`, token: CONNECT_TOKEN, fetch: fetchImpl, ...(timeoutMs ? { timeoutMs } : {}) });

  it('sends the bearer token and reads a missing stream set as null', async () => {
    connect.streamSet = null;
    expect(await client(connect.fetch).streamSet(OWNER)).toBeNull();
    expect(connect.requests).toEqual([{ url: `${CONNECT_URL}/stream-sets/${OWNER}`, authorization: `Bearer ${CONNECT_TOKEN}` }]);
  });

  it('raises typed errors for HTTP failures, unreachable hosts and timeouts', async () => {
    const routeMissing = client(async () => new Response(JSON.stringify({ code: 'route_not_found', message: 'x' }), { status: 404 }));
    await expect(routeMissing.streamSet(OWNER)).rejects.toMatchObject({ kind: 'http', status: 404, code: 'route_not_found' });
    connect.down = true;
    await expect(client(connect.fetch).status()).rejects.toMatchObject({ kind: 'unreachable' });
    const hanging: typeof fetch = (_input, init) => new Promise((_resolve, reject) => {
      init?.signal?.addEventListener('abort', () => reject(init.signal!.reason));
    });
    const err = await client(hanging, 20).nodes().catch((e: unknown) => e);
    expect(err).toBeInstanceOf(ConnectError);
    expect(err).toMatchObject({ kind: 'timeout' });
  });
});

describe('connect feed sync', () => {
  it('creates one provider-owned source per SRT destination on a node', async () => {
    const result = await sync();
    expect(result).toMatchObject({ created: 3, updated: 0, deleted: 0, kept: 0, failed: 0 });
    expect([...sources.keys()].sort()).toEqual([CAM1, CAM2_BACKUP, CAM2].sort());

    const cam1 = sources.get(CAM1)!;
    expect(cam1).toMatchObject({
      name: 'cam1', streamType: 'srt', status: 'active', latency: 300,
      gatewayId: 'connect-venue-1', provider: 'connect', providerRef: 'cam1/openlive',
    });
    expect(cam1.address).not.toContain('feed%20shared');
    expect(decryptAddressPassphrase(cam1.address)).toBe(CAM1_ADDRESS);

    expect(sources.get(CAM2)).toMatchObject({ name: 'cam2 → openlive', status: 'active', address: 'srt://10.0.0.5:20002?mode=caller' });
    expect(sources.get(CAM2)!.latency).toBeUndefined();
    expect(sources.get(CAM2_BACKUP)).toMatchObject({ name: 'cam2 → backup', status: 'inactive' });
  });

  it('writes nothing when nothing changed and updates a re-placed or re-statused feed', async () => {
    await sync();
    sourcesDb.insert.mockClear();
    expect(await sync()).toMatchObject({ created: 0, updated: 0 });
    expect(sourcesDb.insert).not.toHaveBeenCalled();

    connect.status = status({ cam1: 20101 });
    const streams = (connect.status as { streams: Array<{ name: string; destinations: Array<{ id: string; status: string }> }> }).streams;
    streams.find((s) => s.name === 'cam2')!.destinations.find((d) => d.id === 'backup')!.status = 'flowing';
    expect(await sync()).toMatchObject({ created: 0, updated: 2 });
    expect(decryptAddressPassphrase(sources.get(CAM1)!.address)).toBe(CAM1_ADDRESS.replace('20001', '20101'));
    expect(sources.get(CAM2_BACKUP)!.status).toBe('active');
  });

  it('deletes a feed that left the stream set unless a live production holds it', async () => {
    await sync();
    productions.push({ _id: 'prod-1', status: 'active', sources: [{ sourceId: CAM2, mixerInput: 'video_in_0' }] as ProductionDoc['sources'] });
    connect.streamSet!.streams = connect.streamSet!.streams.filter((s) => s.spec.name !== 'cam2');

    expect(await sync()).toMatchObject({ deleted: 1, kept: 1 });
    expect(sources.has(CAM2_BACKUP)).toBe(false);
    expect(sources.get(CAM2)!.status).toBe('inactive');

    productions[0]!.status = 'ended';
    expect(await sync()).toMatchObject({ deleted: 1, kept: 0 });
    expect(sources.has(CAM2)).toBe(false);
    expect(sources.has(CAM1)).toBe(true);
  });

  it('deletes every feed when the stream set itself is gone', async () => {
    await sync();
    connect.streamSet = null;
    expect(await sync()).toMatchObject({ deleted: 3 });
    expect(sources.size).toBe(0);
  });

  it('leaves the sources untouched while open-connect is unreachable or misaddressed', async () => {
    await sync();
    const before = structuredClone([...sources.entries()]);
    sourcesDb.insert.mockClear();

    connect.down = true;
    await expect(sync()).rejects.toMatchObject({ kind: 'unreachable' });
    connect.down = false;
    const wrongBase = createConnectClient({ baseUrl: `${CONNECT_URL}/v1`, token: CONNECT_TOKEN, fetch: connect.fetch });
    await expect(syncConnectOnce(wrongBase, OWNER, log)).rejects.toMatchObject({ kind: 'http', code: 'route_not_found' });

    expect([...sources.entries()]).toEqual(before);
    expect(sourcesDb.insert).not.toHaveBeenCalled();
    expect(sourcesDb.destroy).not.toHaveBeenCalled();
  });
});

describe('connect provider', () => {
  it('is enabled next to the built-in provider and owns its sources', async () => {
    expect(contributionProviders().map((p) => p.id)).toEqual(['builtin', 'connect']);
    await sync();
    expect(providerFor(sources.get(CAM1)!).ownerOf(sources.get(CAM1)!)).toBe('provider');
    const operatorSource = { ...sources.get(CAM1)!, _id: 'src-op', provider: undefined, providerRef: undefined };
    expect(providerFor(operatorSource).id).toBe('builtin');
    expect(providerFor({ ...operatorSource, provider: 'retired' }).id).toBe('builtin');
  });

  it('hands Strom the endpoint from the latest sync', async () => {
    await sync();
    const stale = { ...sources.get(CAM1)! };
    connect.status = status({ cam1: 20202 });
    await sync();
    expect(providerFor(stale).stromAddress(stale)).toBe(CAM1_ADDRESS.replace('20001', '20202'));

    resetConnectView();
    expect(providerFor(stale).stromAddress(stale)).toBe(CAM1_ADDRESS);
  });

  it('maps the source node to a venue with one row per feed per path', async () => {
    await sync();
    const venues = await contributionVenues();
    expect(venues.map((v) => v.id)).toEqual(['connect-venue-1']);
    const [venue] = venues;
    expect(venue).toMatchObject({ name: 'venue-1', health: 'healthy' });
    expect(venue!.lastSeenAt).not.toBeNull();
    expect(venue!.inputs).toEqual([
      {
        inputId: 'cam1/openlive/1', name: 'cam1 · path 1', flowState: 'playing', sourceId: CAM1,
        uplink: { bitrateKbps: 6200, rtt_ms: 18.5, dropped: 3 },
      },
      {
        inputId: 'cam1/openlive/2', name: 'cam1 · path 2', flowState: 'idle', sourceId: CAM1,
        uplink: { bitrateKbps: 400, rtt_ms: null, dropped: 120 },
      },
      { inputId: 'cam2/openlive/1', name: 'cam2 → openlive · path 1', flowState: 'idle', sourceId: CAM2, uplink: null },
      { inputId: 'cam2/backup/1', name: 'cam2 → backup · path 1', flowState: 'idle', sourceId: CAM2_BACKUP, uplink: null },
    ]);
  });

  it('reads venue health from the node status', async () => {
    connect.nodes[0]!.node.status = 'offline';
    await sync();
    expect((await contributionVenues())[0]!.health).toBe('down');
  });

  it('reports feed health from the destination status with one link per measured path', async () => {
    await sync();
    expect(await contributionFeedHealth()).toEqual([
      {
        sourceId: CAM1, venueId: 'connect-venue-1', health: 'healthy',
        links: [{ bitrateKbps: 6200, rttMs: 18.5, dropped: 3 }, { bitrateKbps: 400, rttMs: null, dropped: 120 }],
      },
      { sourceId: CAM2, venueId: 'connect-venue-1', health: 'degraded', links: [] },
      { sourceId: CAM2_BACKUP, venueId: 'connect-venue-1', health: 'down', links: [] },
    ]);
  });
});
