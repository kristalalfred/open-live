import type { FastifyBaseLogger } from 'fastify';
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

export class ContributionError extends Error {
  constructor(message: string, readonly statusCode: 404 | 409 | 502 | 504) {
    super(message);
    this.name = 'ContributionError';
  }
}

export interface NewInput {
  name: string;
  latency?: number;
}

export interface ContributionProvider {
  readonly id: string;
  feeds(): Promise<ContributionFeed[]>;
  ownerOf(source: SourceDoc): FeedOwner;
  stromAddress(source: SourceDoc): string;
  ingest(source: SourceDoc): string | null;
  addInput?(venueId: string, input: NewInput, log: FastifyBaseLogger): Promise<SourceDoc>;
  removeInput?(source: SourceDoc, log: FastifyBaseLogger): Promise<void>;
  feedHealth(): Promise<FeedHealth[]>;
  venues(): Promise<Venue[]>;
  venue(id: string): Promise<Venue | null>;
}
