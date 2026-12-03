import { getSourcesDb } from '../../db/index.js';
import type { SourceDoc } from '../../db/types.js';
import { decryptAddressPassphrase } from '../../lib/srt-passphrase-crypto.js';
import type { ContributionFeed, ContributionProvider, Venue } from '../types.js';
import { CONNECT_PROVIDER_ID, deriveFeedHealth, deriveVenues } from './model.js';
import { connectView } from './sync.js';

function venues(): Venue[] {
  const view = connectView();
  return view ? deriveVenues(view.snapshot, view.feeds, view.synced, view.sightings) : [];
}

export const connectContribution: ContributionProvider = {
  id: CONNECT_PROVIDER_ID,

  async feeds(): Promise<ContributionFeed[]> {
    const result = await getSourcesDb().findTrusted({ selector: { type: 'source', provider: CONNECT_PROVIDER_ID } });
    return (result.docs as SourceDoc[]).map((doc) => ({
      sourceId: doc._id,
      name: doc.name,
      streamType: doc.streamType,
      address: decryptAddressPassphrase(doc.address),
      owner: 'provider',
      venueId: doc.gatewayId ?? null,
    }));
  },

  ownerOf: () => 'provider',

  stromAddress(source) {
    const latest = connectView()?.feeds.find((feed) => feed.ref === source.providerRef)?.address;
    return latest ?? decryptAddressPassphrase(source.address);
  },

  async feedHealth() {
    const view = connectView();
    return view ? deriveFeedHealth(view.snapshot, view.feeds, view.synced) : [];
  },

  async venues() {
    return venues();
  },

  async venue(id) {
    return venues().find((venue) => venue.id === id) ?? null;
  },
};
