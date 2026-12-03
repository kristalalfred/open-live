import { getGatewaysDb, getSourcesDb } from '../db/index.js';
import type { SourceDoc } from '../db/types.js';
import { gatewayToApi } from '../lib/gateway-health.js';
import { decryptAddressPassphrase } from '../lib/srt-passphrase-crypto.js';
import { CONTRIBUTION_STREAM_TYPES, type ContributionFeed, type ContributionProvider, type FeedHealth, type FeedHealthState, type Venue } from './types.js';

function feedHealthOf(venue: Venue, flowState: string): FeedHealthState {
  if (venue.health !== 'healthy') return 'unknown';
  return flowState === 'playing' ? 'healthy' : 'down';
}

export const builtinContribution: ContributionProvider = {
  id: 'builtin',

  async feeds(): Promise<ContributionFeed[]> {
    const result = await getSourcesDb().findTrusted({
      selector: { type: 'source', streamType: { $in: [...CONTRIBUTION_STREAM_TYPES] }, provider: { $exists: false } },
    });
    return (result.docs as SourceDoc[]).map((doc) => ({
      sourceId: doc._id,
      name: doc.name,
      streamType: doc.streamType,
      address: decryptAddressPassphrase(doc.address),
      owner: 'operator',
      venueId: doc.gatewayId ?? null,
    }));
  },

  ownerOf: () => 'operator',

  stromAddress: (source) => decryptAddressPassphrase(source.address),

  ingest: () => null,

  async feedHealth(): Promise<FeedHealth[]> {
    const venues = await this.venues();
    return venues.flatMap((venue) =>
      (venue.inputs ?? []).flatMap((input) =>
        input.sourceId === null
          ? []
          : [{
              sourceId: input.sourceId,
              venueId: venue.id,
              health: feedHealthOf(venue, input.flowState),
              links: input.uplink
                ? [{ bitrateKbps: input.uplink.bitrateKbps, rttMs: input.uplink.rtt_ms, dropped: input.uplink.dropped }]
                : [],
            }],
      ),
    );
  },

  async venues(): Promise<Venue[]> {
    const result = await getGatewaysDb().find({ selector: { type: 'gateway' } });
    const now = new Date();
    return (Array.isArray(result?.docs) ? result.docs : []).map((doc) => gatewayToApi(doc, now));
  },

  async venue(id: string): Promise<Venue | null> {
    try {
      return gatewayToApi(await getGatewaysDb().get(id));
    } catch (err) {
      if ((err as { statusCode?: number } | null)?.statusCode === 404) return null;
      throw err;
    }
  },
};
