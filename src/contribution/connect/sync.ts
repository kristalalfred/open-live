import type { FastifyBaseLogger } from 'fastify';
import { config } from '../../config.js';
import { getDb, getSourcesDb, isDbConnected } from '../../db/index.js';
import type { ProductionDoc, SourceDoc } from '../../db/types.js';
import { decryptAddressPassphrase, encryptAddressPassphrase } from '../../lib/srt-passphrase-crypto.js';
import { ConnectError, createConnectClient, type ConnectClient, type ConnectSocket, type ConnectStatus } from './client.js';
import {
  CONNECT_PROVIDER_ID,
  deriveFeeds,
  nodeHealth,
  type ConnectFeed,
  type ConnectSnapshot,
  type NodeSighting,
} from './model.js';

export interface ConnectView {
  snapshot: ConnectSnapshot;
  feeds: ConnectFeed[];
  synced: ReadonlySet<string>;
  sightings: ReadonlyMap<string, NodeSighting>;
}

let view: ConnectView | null = null;
const sightings = new Map<string, NodeSighting>();

export function connectView(): ConnectView | null {
  return view;
}

export function resetConnectView(): void {
  view = null;
  sightings.clear();
}

export interface SyncResult {
  created: number;
  updated: number;
  deleted: number;
  kept: number;
  failed: number;
  skipped: Array<{ ref: string; reason: string }>;
}

function streamsOf(status: ConnectStatus) {
  const streams = (status as { streams?: unknown }).streams;
  if (!Array.isArray(streams)) {
    throw new ConnectError(`open-connect status is "${String((status as { status?: unknown }).status)}", not serving streams yet`, 'invalid-response');
  }
  return streams as Extract<ConnectStatus, { streams: unknown }>['streams'];
}

async function fetchSnapshot(client: ConnectClient, owner: string): Promise<ConnectSnapshot> {
  const [set, status] = await Promise.all([client.streamSet(owner), client.status()]);
  const streams = set?.streams ?? [];
  const [nodes, sockets] = await Promise.all([
    client.nodes().catch(() => null),
    Promise.all(streams.map(async (s) => [s.spec.name, await client.streamSockets(s.spec.name).catch(() => null)] as const)),
  ]);
  return {
    at: new Date().toISOString(),
    streams,
    status: new Map(streamsOf(status).map((s) => [s.name, s])),
    nodes: nodes ? new Map(nodes.map((n) => [n.node.id, n])) : null,
    sockets: new Map(sockets.filter((entry): entry is readonly [string, ConnectSocket[]] => entry[1] !== null)),
  };
}

function recordSightings(snapshot: ConnectSnapshot): void {
  if (!snapshot.nodes) return;
  for (const [id, node] of snapshot.nodes) {
    const seen = sightings.get(id) ?? { firstSeenAt: snapshot.at, lastSeenAt: null };
    if (nodeHealth(node) === 'healthy') seen.lastSeenAt = snapshot.at;
    sightings.set(id, seen);
  }
}

function sourceStatus(feed: ConnectFeed): SourceDoc['status'] {
  return feed.active ? 'active' : 'inactive';
}

function newDoc(feed: ConnectFeed, address: string, now: string): SourceDoc {
  return {
    _id: feed.sourceId,
    type: 'source',
    name: feed.name,
    address: encryptAddressPassphrase(address),
    streamType: 'srt',
    status: sourceStatus(feed),
    ...(feed.latency !== undefined ? { latency: feed.latency } : {}),
    ...(feed.venueId ? { gatewayId: feed.venueId } : {}),
    provider: CONNECT_PROVIDER_ID,
    providerRef: feed.ref,
    createdAt: now,
    updatedAt: now,
  };
}

function changedDoc(doc: SourceDoc, feed: ConnectFeed, now: string): SourceDoc | null {
  const addressChanged = feed.address !== null && decryptAddressPassphrase(doc.address) !== feed.address;
  const unchanged = !addressChanged
    && doc.name === feed.name
    && doc.status === sourceStatus(feed)
    && doc.latency === feed.latency
    && doc.gatewayId === (feed.venueId ?? undefined);
  if (unchanged) return null;
  const next: SourceDoc = {
    ...doc,
    name: feed.name,
    status: sourceStatus(feed),
    ...(addressChanged ? { address: encryptAddressPassphrase(feed.address!) } : {}),
    updatedAt: now,
  };
  if (feed.latency === undefined) delete next.latency;
  else next.latency = feed.latency;
  if (feed.venueId) next.gatewayId = feed.venueId;
  else delete next.gatewayId;
  return next;
}

async function sourceIdsOnAir(): Promise<Set<string>> {
  const result = await getDb().findTrusted({
    selector: { type: 'production', status: { $in: ['active', 'activating'] } },
    fields: ['sources'],
  });
  const ids = new Set<string>();
  for (const prod of result.docs as unknown as Array<Pick<ProductionDoc, 'sources'>>) {
    for (const assignment of prod.sources ?? []) ids.add(assignment.sourceId);
  }
  return ids;
}

export async function syncConnectOnce(client: ConnectClient, owner: string, log: FastifyBaseLogger): Promise<SyncResult> {
  const snapshot = await fetchSnapshot(client, owner);
  const feeds = deriveFeeds(snapshot);
  recordSightings(snapshot);
  const result: SyncResult = { created: 0, updated: 0, deleted: 0, kept: 0, failed: 0, skipped: [] };
  for (const feed of feeds) {
    if (feed.addressProblem) result.skipped.push({ ref: feed.ref, reason: feed.addressProblem });
  }
  if (!isDbConnected()) {
    view = { snapshot, feeds, synced: view?.synced ?? new Set(), sightings };
    return result;
  }

  const existing = (await getSourcesDb().findTrusted({ selector: { type: 'source', provider: CONNECT_PROVIDER_ID } })).docs as SourceDoc[];
  const byRef = new Map(existing.filter((doc) => doc.providerRef).map((doc) => [doc.providerRef!, doc]));
  const synced = new Set(existing.map((doc) => doc._id));
  const now = new Date().toISOString();

  const write = async (what: string, sourceId: string, op: () => Promise<unknown>): Promise<boolean> => {
    try {
      await op();
      return true;
    } catch (err) {
      result.failed++;
      log.warn({ err, sourceId }, `[connect] Could not ${what} source — retrying on the next sync`);
      return false;
    }
  };

  for (const feed of feeds) {
    const doc = byRef.get(feed.ref);
    if (!doc) {
      if (feed.address === null) continue;
      const address = feed.address;
      if (await write('create', feed.sourceId, () => getSourcesDb().insert(newDoc(feed, address, now)))) {
        result.created++;
        synced.add(feed.sourceId);
      }
      continue;
    }
    const next = changedDoc(doc, feed, now);
    if (next && await write('update', doc._id, () => getSourcesDb().insert(next))) result.updated++;
  }

  const wanted = new Set(feeds.map((feed) => feed.ref));
  const gone = existing.filter((doc) => !doc.providerRef || !wanted.has(doc.providerRef));
  if (gone.length > 0) {
    const onAir = await sourceIdsOnAir();
    for (const doc of gone) {
      if (onAir.has(doc._id)) {
        result.kept++;
        if (doc.status !== 'inactive') {
          await write('deactivate', doc._id, () => getSourcesDb().insert({ ...doc, status: 'inactive', updatedAt: now }));
        }
        continue;
      }
      if (await write('delete', doc._id, () => getSourcesDb().destroy(doc._id, doc._rev!))) {
        result.deleted++;
        synced.delete(doc._id);
      }
    }
  }

  view = { snapshot, feeds, synced, sightings };
  return result;
}

let sharedClient: ConnectClient | null = null;

export function connectClient(): ConnectClient {
  sharedClient ??= createConnectClient({ baseUrl: config.connectUrl!, token: config.connectToken! });
  return sharedClient;
}

export function startConnectSync(log: FastifyBaseLogger): () => void {
  const client = connectClient();
  const owner = config.connectStreamSet!;
  let failing = false;
  let lastSkipped = '[]';
  let timer: NodeJS.Timeout | null = null;
  let stopped = false;

  const tick = async (): Promise<void> => {
    try {
      const result = await syncConnectOnce(client, owner, log);
      if (failing) {
        failing = false;
        log.info({ owner }, '[connect] open-connect answers again');
      }
      const { skipped, ...counts } = result;
      if (counts.created || counts.updated || counts.deleted) log.info({ owner, ...counts }, '[connect] Synced contribution feeds');
      const skippedKey = JSON.stringify(skipped);
      if (skippedKey !== lastSkipped) {
        lastSkipped = skippedKey;
        if (skipped.length > 0) log.warn({ owner, skipped }, '[connect] Feeds without a usable SRT address');
      }
    } catch (err) {
      if (!failing) {
        failing = true;
        log.warn({ err, owner }, '[connect] open-connect sync failed — keeping sources as they are and retrying');
      }
    }
    if (!stopped) timer = setTimeout(() => void tick(), config.connectPollIntervalMs);
  };

  log.info({ url: new URL(config.connectUrl!).origin, owner, pollMs: config.connectPollIntervalMs }, '[connect] Contribution feed sync started');
  void tick();
  return () => {
    stopped = true;
    if (timer) clearTimeout(timer);
  };
}
