import { describe, it, expect, vi, beforeEach } from 'vitest';
import type { GatewayDoc, SourceDoc } from '../db/types.js';

const gatewaysStore = new Map<string, GatewayDoc>();
const sourceDocs: SourceDoc[] = [];

const gatewaysDb = {
  get: vi.fn(async (id: string) => {
    const doc = gatewaysStore.get(id);
    if (!doc) throw Object.assign(new Error('not_found'), { statusCode: 404 });
    return doc;
  }),
  find: vi.fn(async () => ({ docs: Array.from(gatewaysStore.values()) })),
};

const sourcesDb = {
  findTrusted: vi.fn(async () => ({ docs: sourceDocs })),
};

vi.mock('../db/index.js', () => ({
  getGatewaysDb: () => gatewaysDb,
  getSourcesDb: () => sourcesDb,
}));

const { contributionProviders } = await import('../contribution/index.js');
const [provider] = contributionProviders();
if (!provider) throw new Error('no contribution provider enabled');

function source(overrides: Partial<SourceDoc>): SourceDoc {
  return {
    _id: 'src-1', type: 'source', name: 'cam', address: 'srt://host:9000', streamType: 'srt',
    status: 'active', createdAt: 'x', updatedAt: 'x', ...overrides,
  };
}

function gateway(overrides: Partial<GatewayDoc>): GatewayDoc {
  return {
    _id: 'gw-1', type: 'gateway', name: 'venue', tokenHash: 'a'.repeat(64),
    lastSeenAt: new Date().toISOString(), createdAt: 'x', updatedAt: 'x', ...overrides,
  };
}

beforeEach(() => {
  gatewaysStore.clear();
  sourceDocs.length = 0;
  vi.clearAllMocks();
});

describe('builtin contribution provider', () => {
  it('is the only provider enabled by default', () => {
    expect(contributionProviders()).toHaveLength(1);
    expect(provider.id).toBe('builtin');
  });

  it('lists SRT and EFP sources as operator-owned feeds with their gateway as venue', async () => {
    sourceDocs.push(
      source({ _id: 'src-a', name: 'A', gatewayId: 'gw-1' }),
      source({ _id: 'src-b', name: 'B', streamType: 'efp', address: 'srt://:9001?mode=listener' }),
    );
    expect(await provider.feeds()).toEqual([
      { sourceId: 'src-a', name: 'A', streamType: 'srt', address: 'srt://host:9000', owner: 'operator', venueId: 'gw-1' },
      { sourceId: 'src-b', name: 'B', streamType: 'efp', address: 'srt://:9001?mode=listener', owner: 'operator', venueId: null },
    ]);
    expect(sourcesDb.findTrusted).toHaveBeenCalledWith({
      selector: { type: 'source', streamType: { $in: ['srt', 'efp'] }, provider: { $exists: false } },
    });
  });

  it('owns no source and hands Strom the stored address', () => {
    const doc = source({ address: 'srt+relay://abcdefghijklmnopqrstuv' });
    expect(provider.ownerOf(doc)).toBe('operator');
    expect(provider.stromAddress(doc)).toBe('srt+relay://abcdefghijklmnopqrstuv');
  });

  it('reads venues and their health from gateways', async () => {
    gatewaysStore.set('gw-1', gateway({ _id: 'gw-1' }));
    gatewaysStore.set('gw-2', gateway({ _id: 'gw-2', lastSeenAt: null }));
    const venues = await provider.venues();
    expect(venues.map((v) => [v.id, v.health])).toEqual([['gw-1', 'healthy'], ['gw-2', 'unknown']]);
    expect(venues[0]).not.toHaveProperty('tokenHash');
  });

  it('returns null for an unknown venue and rethrows other errors', async () => {
    expect(await provider.venue('gw-nope')).toBeNull();
    gatewaysDb.get.mockRejectedValueOnce(Object.assign(new Error('down'), { statusCode: 503 }));
    await expect(provider.venue('gw-1')).rejects.toThrow('down');
  });

  it('derives feed health and link metrics from gateway inputs', async () => {
    const stale = new Date(Date.now() - 3_600_000).toISOString();
    gatewaysStore.set('gw-1', gateway({
      _id: 'gw-1',
      inputs: [
        { inputId: 'i1', name: 'cam1', flowState: 'playing', sourceId: 'src-a', uplink: { bitrateKbps: 6200, rtt_ms: 18, dropped: 2 } },
        { inputId: 'i2', name: 'cam2', flowState: 'idle', sourceId: 'src-b', uplink: null },
        { inputId: 'i3', name: 'cam3', flowState: 'playing', sourceId: null, uplink: null },
      ],
    }));
    gatewaysStore.set('gw-2', gateway({
      _id: 'gw-2',
      lastSeenAt: stale,
      inputs: [{ inputId: 'i1', name: 'cam4', flowState: 'playing', sourceId: 'src-c', uplink: null }],
    }));
    expect(await provider.feedHealth()).toEqual([
      { sourceId: 'src-a', venueId: 'gw-1', health: 'healthy', links: [{ bitrateKbps: 6200, rttMs: 18, dropped: 2 }] },
      { sourceId: 'src-b', venueId: 'gw-1', health: 'down', links: [] },
      { sourceId: 'src-c', venueId: 'gw-2', health: 'unknown', links: [] },
    ]);
  });
});
