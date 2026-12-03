import type { FastifyBaseLogger } from 'fastify';
import { config, type ContributionProviderId } from '../config.js';
import type { SourceDoc } from '../db/types.js';
import { builtinContribution } from './builtin.js';
import { connectContribution } from './connect/provider.js';
import { ContributionError, type ContributionFeed, type ContributionProvider, type FeedHealth, type NewInput, type Venue } from './types.js';

export type { ContributionFeed, ContributionProvider, FeedHealth, FeedHealthState, FeedLink, FeedOwner, NewInput, Venue } from './types.js';
export { CONTRIBUTION_STREAM_TYPES, ContributionError } from './types.js';

const PROVIDERS: Record<ContributionProviderId, ContributionProvider> = {
  builtin: builtinContribution,
  connect: connectContribution,
};

export function contributionProviders(): ContributionProvider[] {
  return config.contributionProviders.map((id) => PROVIDERS[id]);
}

export function providerFor(source: SourceDoc): ContributionProvider {
  return (source.provider && contributionProviders().find((p) => p.id === source.provider)) || builtinContribution;
}

export async function contributionFeeds(): Promise<ContributionFeed[]> {
  return (await Promise.all(contributionProviders().map((p) => p.feeds()))).flat();
}

export async function contributionFeedHealth(): Promise<FeedHealth[]> {
  return (await Promise.all(contributionProviders().map((p) => p.feedHealth()))).flat();
}

export async function contributionVenues(): Promise<Venue[]> {
  return (await Promise.all(contributionProviders().map((p) => p.venues()))).flat();
}

export async function contributionVenue(id: string): Promise<Venue | null> {
  for (const provider of contributionProviders()) {
    const venue = await provider.venue(id);
    if (venue) return venue;
  }
  return null;
}

export async function addVenueInput(venueId: string, input: NewInput, log: FastifyBaseLogger): Promise<SourceDoc> {
  for (const provider of contributionProviders()) {
    const venue = await provider.venue(venueId);
    if (!venue) continue;
    if (!venue.acceptsInputs || !provider.addInput) throw new ContributionError(`Venue "${venue.name}" does not take new inputs`, 409);
    return provider.addInput(venueId, input, log);
  }
  throw new ContributionError(`Venue "${venueId}" not found`, 404);
}
