import type { SourceDoc, StreamType } from '../db/types.js';
import type { GatewayApi } from '../lib/gateway-health.js';

export const CONTRIBUTION_STREAM_TYPES: ReadonlySet<StreamType> = new Set(['srt', 'efp']);

export type FeedOwner = 'provider' | 'operator';

export interface ContributionFeed {
  sourceId: string;
  name: string;
  streamType: StreamType;
  address: string;
  owner: FeedOwner;
  venueId: string | null;
}

export interface FeedLink {
  bitrateKbps: number;
  rttMs: number | null;
  dropped: number;
}

export type FeedHealthState = 'healthy' | 'degraded' | 'down' | 'unknown';

export interface FeedHealth {
  sourceId: string;
  venueId: string;
  health: FeedHealthState;
  links: FeedLink[];
}

export type Venue = GatewayApi;

export interface ContributionProvider {
  readonly id: string;
  feeds(): Promise<ContributionFeed[]>;
  ownerOf(source: SourceDoc): FeedOwner;
  stromAddress(source: SourceDoc): string;
  feedHealth(): Promise<FeedHealth[]>;
  venues(): Promise<Venue[]>;
  venue(id: string): Promise<Venue | null>;
}
