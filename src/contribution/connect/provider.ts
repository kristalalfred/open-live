import type { FastifyBaseLogger } from 'fastify';
import { getSourcesDb } from '../../db/index.js';
import type { SourceDoc } from '../../db/types.js';
import { decryptAddressPassphrase } from '../../lib/srt-passphrase-crypto.js';
import { config } from '../../config.js';
import { ContributionError, type ContributionFeed, type ContributionProvider, type NewInput, type Venue } from '../types.js';
import { addInput, inputContext, removeInput } from './inputs.js';
import { CONNECT_PROVIDER_ID, deriveFeedHealth, deriveVenues, venueNodeOf } from './model.js';
import { connectClient, connectView } from './sync.js';

function venues(): Venue[] {
  const view = connectView();
  return view ? deriveVenues(view.snapshot, view.feeds, view.synced, view.sightings, config.connectDeliveryNode) : [];
}

function context(log: FastifyBaseLogger) {
  const ctx = inputContext(log, connectClient());
  if (!ctx) throw new ContributionError('open-connect inputs need CONNECT_DELIVERY_NODE and CONNECT_STREAM_SET', 409);
  return ctx;
}

function feedOf(source: SourceDoc) {
  return connectView()?.feeds.find((feed) => feed.ref === source.providerRef);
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
    return feedOf(source)?.address ?? decryptAddressPassphrase(source.address);
  },

  ingest(source) {
    return feedOf(source)?.ingest ?? null;
  },

  async addInput(venueId: string, input: NewInput, log: FastifyBaseLogger) {
    const node = venueNodeOf(venueId);
    if (!node) throw new ContributionError(`Venue "${venueId}" is not an open-connect node`, 404);
    return addInput(context(log), node, input);
  },

  async removeInput(source: SourceDoc, log: FastifyBaseLogger) {
    if (!config.connectDeliveryNode) throw new ContributionError(`Source is managed by the ${CONNECT_PROVIDER_ID} contribution provider`, 409);
    const stream = source.providerRef?.split('/')[0];
    if (!stream) throw new ContributionError('Source has no open-connect stream', 409);
    await removeInput(context(log), stream);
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
