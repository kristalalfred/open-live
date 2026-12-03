import type { FastifyBaseLogger } from 'fastify';
import { config } from '../../config.js';
import { getSourcesDb } from '../../db/index.js';
import type { SourceDoc } from '../../db/types.js';
import { ContributionError, type NewInput } from '../types.js';
import { ConnectError, type ConnectClient, type ConnectStreamSpec } from './client.js';
import { CONNECT_DESTINATION_ID, connectSourceId, inputStreamSpec, streamNameFor } from './model.js';
import { syncConnectOnce } from './sync.js';

const MAX_WRITE_ATTEMPTS = 4;
const SETTLE_POLL_MS = 500;
const SETTLE_TIMEOUT_MS = 10_000;

export interface InputContext {
  client: ConnectClient;
  owner: string;
  deliveryNode: string;
  maxLatencyMs: number;
  log: FastifyBaseLogger;
}

export function inputContext(log: FastifyBaseLogger, client: ConnectClient): InputContext | null {
  if (!config.connectDeliveryNode || !config.connectStreamSet) return null;
  return {
    client,
    owner: config.connectStreamSet,
    deliveryNode: config.connectDeliveryNode,
    maxLatencyMs: config.connectMaxLatencyMs,
    log,
  };
}

function isStale(err: unknown): boolean {
  return err instanceof ConnectError && err.status === 412;
}

function isOwnershipConflict(err: unknown): boolean {
  return err instanceof ConnectError && err.status === 409 && err.code === 'ownership_conflict';
}

function upstream(err: unknown): ContributionError {
  return new ContributionError(err instanceof Error ? err.message : String(err), 502);
}

async function rewriteSet(
  ctx: InputContext,
  change: (streams: ConnectStreamSpec[], taken: Set<string>) => { streams: ConnectStreamSpec[]; prune: boolean; name: string },
): Promise<string> {
  const outside = new Set<string>();
  for (let attempt = 1; ; attempt++) {
    let versioned;
    try {
      versioned = await ctx.client.versionedStreamSet(ctx.owner);
    } catch (err) {
      throw upstream(err);
    }
    const current = (versioned.set?.streams ?? []).map((stream) => stream.spec as ConnectStreamSpec);
    const taken = new Set([...outside, ...current.map((stream) => stream.name)]);
    const next = change(current, taken);
    try {
      await ctx.client.applyStreamSet(ctx.owner, { streams: next.streams, prune: next.prune }, versioned.etag);
      return next.name;
    } catch (err) {
      if (attempt >= MAX_WRITE_ATTEMPTS) throw upstream(err);
      if (isOwnershipConflict(err)) {
        outside.add(next.name);
        continue;
      }
      if (isStale(err)) continue;
      throw upstream(err);
    }
  }
}

async function syncNow(ctx: InputContext): Promise<void> {
  try {
    await syncConnectOnce(ctx.client, ctx.owner, ctx.log);
  } catch (err) {
    ctx.log.warn({ err }, '[connect] Sync after a stream-set write failed');
  }
}

async function placedSource(ctx: InputContext, id: string): Promise<SourceDoc | null> {
  const deadline = Date.now() + SETTLE_TIMEOUT_MS;
  for (;;) {
    await syncNow(ctx);
    const doc = await sourceDoc(id);
    if (doc || Date.now() >= deadline) return doc;
    await new Promise((resolve) => setTimeout(resolve, SETTLE_POLL_MS));
  }
}

async function sourceDoc(id: string): Promise<SourceDoc | null> {
  try {
    return await getSourcesDb().get(id);
  } catch (err) {
    if ((err as { statusCode?: number } | null)?.statusCode === 404) return null;
    throw err;
  }
}

export async function addInput(ctx: InputContext, venueNode: string, input: NewInput): Promise<SourceDoc> {
  if (venueNode === ctx.deliveryNode) throw new ContributionError(`Node "${venueNode}" delivers to Strom and takes no inputs`, 409);
  const stream = await rewriteSet(ctx, (streams, taken) => {
    const name = streamNameFor(input.name, taken);
    const spec = inputStreamSpec({
      stream: name,
      venueNode,
      deliveryNode: ctx.deliveryNode,
      maxLatencyMs: ctx.maxLatencyMs,
      ...(input.latency !== undefined ? { latency: input.latency } : {}),
    });
    return { streams: [...streams, spec], prune: false, name };
  });
  const id = connectSourceId(stream, CONNECT_DESTINATION_ID);
  const doc = await placedSource(ctx, id);
  if (!doc) throw new ContributionError(`open-connect accepted stream "${stream}" but has not placed it yet`, 504);
  return doc;
}

export async function removeInput(ctx: InputContext, stream: string): Promise<void> {
  await rewriteSet(ctx, (streams) => {
    const spec = streams.find((candidate) => candidate.name === stream);
    if (spec && spec.destinations.length > 1) {
      throw new ContributionError(`Stream "${stream}" feeds ${spec.destinations.length} destinations; remove it in open-connect`, 409);
    }
    return { streams: streams.filter((candidate) => candidate.name !== stream), prune: true, name: stream };
  });
  await syncNow(ctx);
}
