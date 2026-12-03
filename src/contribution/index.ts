import { config } from '../config.js';
import { builtinContribution } from './builtin.js';
import type { ContributionProvider } from './types.js';

export type { ContributionFeed, ContributionProvider, FeedHealth, FeedLink, FeedOwner, Venue } from './types.js';
export { CONTRIBUTION_STREAM_TYPES } from './types.js';

export type ContributionProviderId = 'builtin';

const PROVIDERS: Record<ContributionProviderId, ContributionProvider> = {
  builtin: builtinContribution,
};

export function contributionProvider(): ContributionProvider {
  return PROVIDERS[config.contributionProvider];
}
