import { createHash } from 'crypto';
import type { GatewayHealth, GatewayInputStatus } from '../../db/types.js';
import { srtUrl } from '../../lib/url-validation.js';
import type { FeedHealth, FeedHealthState, FeedLink, Venue } from '../types.js';
import type { ConnectNode, ConnectSocket, ConnectStream, ConnectStreamSpec, ConnectStreamStatus } from './client.js';

export const CONNECT_PROVIDER_ID = 'connect';
export const CONNECT_DESTINATION_ID = 'openlive';

const MAX_SOURCE_ID_LENGTH = 128;
const MIN_LATENCY_MS = 20;
const MAX_LATENCY_MS = 8000;
const ACTIVE_STATUSES: ReadonlySet<string> = new Set(['flowing', 'degraded']);

export interface ConnectSnapshot {
  at: string;
  streams: ConnectStream[];
  status: Map<string, ConnectStreamStatus>;
  nodes: Map<string, ConnectNode> | null;
  sockets: Map<string, ConnectSocket[]>;
}

export interface ConnectFeed {
  ref: string;
  sourceId: string;
  name: string;
  stream: string;
  destination: string;
  sourceNode: string | null;
  venueId: string | null;
  paths: number;
  address: string | null;
  addressProblem: string | null;
  ingest: string | null;
  latency: number | undefined;
  status: string | null;
  active: boolean;
}

export function connectSourceId(stream: string, destination: string): string {
  const readable = `src-connect-${stream}.${destination}`;
  if (readable.length <= MAX_SOURCE_ID_LENGTH) return readable;
  return `src-connect-${createHash('sha256').update(`${stream}\0${destination}`).digest('hex').slice(0, 32)}`;
}

export function connectVenueId(node: string): string {
  return `connect-${node}`;
}

function nodeOf(endpoint: unknown): string | null {
  if (!endpoint || typeof endpoint !== 'object') return null;
  for (const value of Object.values(endpoint)) {
    const node = (value as { node?: unknown } | null)?.node;
    if (typeof node === 'string') return node;
  }
  return null;
}

interface SrtDestination {
  id: string;
  paths: number;
  passphrase: string | null;
  latency: number | null;
}

function nodeHostedSrtDestinations(stream: ConnectStream): SrtDestination[] {
  return stream.spec.destinations.flatMap((entry) => {
    const destination = entry as {
      id?: unknown;
      paths?: unknown;
      srt?: { node?: unknown; passphrase?: unknown; latency?: unknown } | null;
    };
    const srt = destination.srt;
    if (typeof destination.id !== 'string' || !srt || typeof srt.node !== 'string') return [];
    const paths = destination.paths;
    return [{
      id: destination.id,
      paths: paths === 2 ? 2 : 1,
      passphrase: typeof srt.passphrase === 'string' && srt.passphrase !== '' ? srt.passphrase : null,
      latency: typeof srt.latency === 'number' ? srt.latency : null,
    }];
  });
}

const SRT_ENDPOINT_RE = /^srt:\/\/([^/?#]+)(?:\?([^#]*))?$/i;
const PARAMS_SET_HERE: ReadonlySet<string> = new Set(['mode', 'passphrase', 'pbkeylen']);

export function callerAddress(endpointUrl: string, passphrase: string | null): string {
  const match = SRT_ENDPOINT_RE.exec(endpointUrl.trim());
  if (!match) throw new Error(`endpoint url "${endpointUrl}" is not an srt:// address`);
  const kept = (match[2] ?? '')
    .split('&')
    .filter((param) => param !== '' && !PARAMS_SET_HERE.has(param.split('=', 1)[0]!.toLowerCase()));
  const params = ['mode=caller', ...kept, ...(passphrase ? [`passphrase=${encodeURIComponent(passphrase)}`] : [])];
  const address = `srt://${match[1]}?${params.join('&')}`;
  srtUrl(address, { newValue: true, allowPrivateHost: true });
  return address;
}

export function deriveFeeds(snapshot: ConnectSnapshot): ConnectFeed[] {
  return snapshot.streams.flatMap((stream) => {
    const name = stream.spec.name;
    const destinations = nodeHostedSrtDestinations(stream);
    const sourceNode = nodeOf(stream.spec.source);
    const streamStatus = snapshot.status.get(name);
    return destinations.map((destination): ConnectFeed => {
      const destinationStatus = streamStatus?.destinations.find((d) => d.id === destination.id);
      let address: string | null = null;
      let addressProblem: string | null = null;
      const url = destinationStatus?.endpoint?.url;
      if (url) {
        try {
          address = callerAddress(url, destination.passphrase);
        } catch (err) {
          addressProblem = err instanceof Error ? err.message : 'invalid endpoint url';
        }
      }
      const latency = destination.latency !== null && destination.latency >= MIN_LATENCY_MS && destination.latency <= MAX_LATENCY_MS
        ? destination.latency
        : undefined;
      const status = destinationStatus?.status ?? null;
      return {
        ref: `${name}/${destination.id}`,
        sourceId: connectSourceId(name, destination.id),
        name: destinations.length === 1 ? name : `${name} → ${destination.id}`,
        stream: name,
        destination: destination.id,
        sourceNode,
        venueId: sourceNode ? connectVenueId(sourceNode) : null,
        paths: destination.paths,
        address,
        addressProblem,
        ingest: streamStatus?.ingress?.url ?? null,
        latency,
        status,
        active: status !== null && ACTIVE_STATUSES.has(status),
      };
    });
  });
}

interface PathRow {
  path: number;
  socket: ConnectSocket | undefined;
}

function pathRows(snapshot: ConnectSnapshot, feed: ConnectFeed): PathRow[] {
  const sockets = (snapshot.sockets.get(feed.stream) ?? []).filter(
    (s) => s.node === feed.sourceNode && s.end === 'egress' && s.destination === feed.destination,
  );
  const paths = new Set<number>();
  for (let path = 1; path <= feed.paths; path++) paths.add(path);
  for (const socket of sockets) paths.add(socket.path ?? 1);
  return [...paths].sort((a, b) => a - b).map((path) => ({ path, socket: sockets.find((s) => (s.path ?? 1) === path) }));
}

function linkOf(socket: ConnectSocket | undefined): GatewayInputStatus['uplink'] {
  const stats = socket?.stats;
  if (!stats) return null;
  return {
    bitrateKbps: Math.round(stats.rate_mbps * 1000),
    rtt_ms: typeof stats.rtt_ms === 'number' ? stats.rtt_ms : null,
    dropped: stats.packets_sent_lost,
  };
}

export function nodeHealth(node: ConnectNode | undefined): GatewayHealth {
  switch (node?.node.status) {
    case 'ready':
    case 'degraded':
      return 'healthy';
    case 'offline':
      return 'down';
    default:
      return 'unknown';
  }
}

export interface NodeSighting {
  firstSeenAt: string;
  lastSeenAt: string | null;
}

export function deriveVenues(
  snapshot: ConnectSnapshot,
  feeds: ConnectFeed[],
  synced: ReadonlySet<string>,
  sightings: ReadonlyMap<string, NodeSighting>,
  deliveryNode?: string,
): Venue[] {
  const byNode = new Map<string, ConnectFeed[]>();
  if (deliveryNode && snapshot.nodes) {
    for (const node of snapshot.nodes.keys()) {
      if (node !== deliveryNode) byNode.set(node, []);
    }
  }
  for (const feed of feeds) {
    if (!feed.sourceNode) continue;
    byNode.set(feed.sourceNode, [...(byNode.get(feed.sourceNode) ?? []), feed]);
  }
  return [...byNode.entries()].sort(([a], [b]) => a.localeCompare(b)).map(([node, nodeFeeds]) => ({
    id: connectVenueId(node),
    name: node,
    acceptsInputs: deliveryNode !== undefined && node !== deliveryNode,
    health: snapshot.nodes ? nodeHealth(snapshot.nodes.get(node)) : 'unknown',
    lastSeenAt: sightings.get(node)?.lastSeenAt ?? null,
    inputs: nodeFeeds.flatMap((feed) =>
      pathRows(snapshot, feed).map(({ path, socket }) => ({
        inputId: `${feed.ref}/${path}`,
        name: `${feed.name} · path ${path}`,
        flowState: socket?.condition === 'flowing' ? 'playing' as const : 'idle' as const,
        sourceId: synced.has(feed.sourceId) ? feed.sourceId : null,
        uplink: linkOf(socket),
      })),
    ),
    createdAt: sightings.get(node)?.firstSeenAt ?? snapshot.at,
    updatedAt: snapshot.at,
  }));
}

function feedHealthState(status: string | null): FeedHealthState {
  switch (status) {
    case 'flowing':
      return 'healthy';
    case 'degraded':
      return 'degraded';
    case 'failed':
    case 'awaiting_input':
    case 'idle':
      return 'down';
    default:
      return 'unknown';
  }
}

export function deriveFeedHealth(snapshot: ConnectSnapshot, feeds: ConnectFeed[], synced: ReadonlySet<string>): FeedHealth[] {
  return feeds.flatMap((feed) => {
    if (!synced.has(feed.sourceId) || !feed.venueId) return [];
    const links = pathRows(snapshot, feed).flatMap(({ socket }): FeedLink[] => {
      const link = linkOf(socket);
      return link ? [{ bitrateKbps: link.bitrateKbps, rttMs: link.rtt_ms, dropped: link.dropped }] : [];
    });
    return [{ sourceId: feed.sourceId, venueId: feed.venueId, health: feedHealthState(feed.status), links }];
  });
}

const STREAM_NAME_MAX = 63;

function slug(name: string): string {
  const base = name
    .normalize('NFKD')
    .replace(/\p{M}/gu, '')
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, '-')
    .replace(/^-+|-+$/g, '');
  return base || 'feed';
}

export function streamNameFor(name: string, taken: ReadonlySet<string>): string {
  const base = slug(name).slice(0, STREAM_NAME_MAX).replace(/-+$/, '');
  if (!taken.has(base)) return base;
  for (let n = 2; ; n++) {
    const suffix = `-${n}`;
    const candidate = `${base.slice(0, STREAM_NAME_MAX - suffix.length).replace(/-+$/, '')}${suffix}`;
    if (!taken.has(candidate)) return candidate;
  }
}

export interface InputSpec {
  stream: string;
  venueNode: string;
  deliveryNode: string;
  maxLatencyMs: number;
  latency?: number;
}

export function inputStreamSpec(input: InputSpec): ConnectStreamSpec {
  return {
    format_policy: 'report',
    name: input.stream,
    enabled: true,
    source: { srt: { node: input.venueNode } },
    destinations: [{
      id: CONNECT_DESTINATION_ID,
      paths: 2,
      delivery: { mode: 'low_latency', max_latency_ms: input.maxLatencyMs },
      srt: { node: input.deliveryNode, ...(input.latency !== undefined ? { latency: input.latency } : {}) },
    }],
  };
}

export function venueNodeOf(venueId: string): string | null {
  const prefix = connectVenueId('');
  return venueId.startsWith(prefix) && venueId.length > prefix.length ? venueId.slice(prefix.length) : null;
}
