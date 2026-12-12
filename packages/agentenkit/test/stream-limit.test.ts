import { describe, expect, it } from 'bun:test';
import { simulateReadableStream } from 'ai';
import { z } from 'zod';
import type { LanguageModelV1StreamPart } from './v1-mock.js';
import { MockLanguageModelV1 } from './v1-mock.js';
import { setupAgentCore } from '../src/runtime.js';
import { MemoryAdminStore } from '../src/admin/memory.js';
import { MemoryBus, MemoryKv, MemoryQueue, MemoryRunStreams, MemoryStorage } from '../src/adapters/memory.js';
import { StreamFullError } from '../src/ports/streams.js';
import type { FollowFrame } from '../src/core/follow.js';
import { closeLostSegment, openSegment } from '../src/core/segment.js';
import { ChunkBatcher } from '../src/core/stream.js';
import { isStreamEnd, type StreamEvent, type StreamItem } from '../src/core/stream-events.js';
import { agentTool } from '../src/core/tools.js';
import { resolveConfig } from '../src/core/types.js';

// A run stream store has a limit on items per stream (Flow: 20,000). An
// append past it is refused, but the end item from close never is. The Go
// package runs the same cases under the same names (stream_limit_test.go,
// core/chunk_batcher_test.go).

/** Refuses appends that would take a stream past `limit` items with
 *  StreamFullError, the way the Flow adapter reports Flow's 413 StreamFull.
 *  Close is never refused. With `failAt` set, that append (1 is the first)
 *  fails once with some other error. */
class FullStreams extends MemoryRunStreams {
  private count = new Map<string, number>();
  private calls = 0;
  failAt = 0;
  refused = 0;
  /** Appends tried after the first refusal. */
  afterCut = 0;
  /** Items in the append that `failAt` failed. */
  dropped = 0;

  constructor(private readonly limit: number) {
    super();
  }

  /** A stream whose end item a reader does not get until it stops: the
   *  end is in the store, but not read yet. */
  holdEndOf = '';

  override async *read(streamId: string, after: string | null, signal?: AbortSignal): AsyncIterable<StreamItem> {
    for await (const item of super.read(streamId, after, signal)) {
      if (streamId === this.holdEndOf && isStreamEnd(item)) {
        await new Promise<void>((resolve) => signal?.addEventListener('abort', () => resolve(), { once: true }));
        return;
      }
      yield item;
    }
  }

  override async append(streamId: string, events: StreamEvent[]) {
    if (++this.calls === this.failAt) {
      this.dropped = events.length;
      throw new Error('503 Service Unavailable');
    }
    if (this.refused > 0) this.afterCut++;
    const n = (this.count.get(streamId) ?? 0) + events.length;
    if (n > this.limit) {
      this.refused++;
      throw new StreamFullError(streamId);
    }
    this.count.set(streamId, n);
    return super.append(streamId, events);
  }
}

/** Calls lookup once, then answers "the final answer". */
function lookupModel() {
  let call = 0;
  return new MockLanguageModelV1({
    provider: 'mock',
    modelId: 'mock',
    doStream: async () => {
      const chunks: LanguageModelV1StreamPart[] = call++ === 0
        ? [
          { type: 'tool-call', toolCallType: 'function', toolCallId: 'c1', toolName: 'lookup', args: '{"q":"x"}' },
          { type: 'finish', finishReason: 'tool-calls', usage: { promptTokens: 10, completionTokens: 5 } },
        ]
        : [
          { type: 'text-delta', textDelta: 'the final answer' },
          { type: 'finish', finishReason: 'stop', usage: { promptTokens: 10, completionTokens: 5 } },
        ];
      return { stream: simulateReadableStream({ chunks }), rawCall: { rawPrompt: null, rawSettings: {} } };
    },
  });
}

async function limitRuntime(limit: number) {
  const queue = new MemoryQueue();
  const streams = new FullStreams(limit);
  const model = lookupModel();
  const bus = new MemoryBus();
  const runtime = await setupAgentCore({
    storage: new MemoryStorage(), admin: new MemoryAdminStore(), bus, queue, kv: new MemoryKv(),
    streams,
    resolveModel: () => ({ instance: () => model, contextWindow: 128_000 }),
    config: resolveConfig({ streamFlushMs: 0, runMaxAttempts: 1 }),
  });
  const chat = runtime.createStreamTextAgent({
    name: 'chat', model: 'gpt-4o',
    tools: { lookup: agentTool({ inputSchema: z.object({ q: z.string() }), execute: async () => 'ok' }) },
  });
  return { runtime, queue, streams, bus, chat };
}

async function items(streams: MemoryRunStreams, streamId: string): Promise<StreamItem[]> {
  return (await streams.snapshot(streamId))?.items ?? [];
}

/** Read frames until `done` holds, or fail after a second. */
async function readUntil(gen: AsyncGenerator<FollowFrame>, done: (frames: FollowFrame[]) => boolean) {
  const frames: FollowFrame[] = [];
  const timeout = setTimeout(() => void gen.return(undefined as never), 1000);
  for await (const frame of gen) {
    frames.push(frame);
    if (done(frames)) break;
  }
  clearTimeout(timeout);
  await gen.return(undefined as never);
  return frames;
}

const endsWithSnapshot = (f: FollowFrame[]) => f.at(-1)?.kind === 'snapshot';

/** The next frame, or a failure after a second. */
async function nextFrame(gen: AsyncGenerator<FollowFrame>): Promise<FollowFrame> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  const late = new Promise<never>((_, reject) => {
    timer = setTimeout(() => reject(new Error('no frame within a second')), 1000);
  });
  try {
    const next = await Promise.race([gen.next(), late]);
    if (next.done) throw new Error('the follow ended');
    return next.value;
  } finally {
    clearTimeout(timer);
  }
}

describe('stream limit', () => {
  it('a refused append stops the stream, and its end says it is incomplete', async () => {
    // RUN_STARTED, TOOL_CALL_START + TOOL_CALL_END, TOOL_CALL_RESULT fit;
    // the step's STEP_FINISHED is refused.
    const r = await limitRuntime(4);
    const ran = await r.chat.run({ prompt: 'hi' });
    await r.runtime.worker.handleJob(r.queue.items.shift()!);

    const got = await items(r.streams, `${ran.runId}:1`);
    // No gap: nothing after the refusal.
    expect(got.map((i) => i.type)).toEqual([
      'RUN_STARTED', 'TOOL_CALL_START', 'TOOL_CALL_END', 'TOOL_CALL_RESULT', 'RUN_FINISHED',
    ]);
    expect(r.streams.afterCut).toBe(0); // no append is tried after the refusal
    expect(got.at(-1)).toMatchObject({ type: 'RUN_FINISHED', status: 'finished', incomplete: true });

    const logged = await r.runtime.events.since(ran.threadId, -1);
    expect(logged.filter((e) => e.type === 'RUN_ENDED').at(-1)?.payload).toMatchObject({ incomplete: true });
  });

  it('a stream with no refusal ends without the incomplete flag', async () => {
    const r = await limitRuntime(1000);
    const ran = await r.chat.run({ prompt: 'hi' });
    await r.runtime.worker.handleJob(r.queue.items.shift()!);
    const got = await items(r.streams, `${ran.runId}:1`);
    expect(JSON.stringify(got.at(-1))).not.toContain('incomplete');
  });

  it('another append error drops that batch only, and the stream goes on whole at its end', async () => {
    const clean = await limitRuntime(1000);
    const cleanRan = await clean.chat.run({ prompt: 'hi' });
    await clean.runtime.worker.handleJob(clean.queue.items.shift()!);
    const want = (await items(clean.streams, `${cleanRan.runId}:1`)).length;

    const r = await limitRuntime(1000);
    r.streams.failAt = 2; // the append after RUN_STARTED
    const ran = await r.chat.run({ prompt: 'hi' });
    await r.runtime.worker.handleJob(r.queue.items.shift()!);

    const got = await items(r.streams, `${ran.runId}:1`);
    expect(r.streams.dropped).toBeGreaterThan(0); // an append failed
    expect(got).toHaveLength(want - r.streams.dropped); // only the failed batch is missing
    expect(JSON.stringify(got)).toContain('the final answer'); // later appends went on
    expect(got.at(-1)).toMatchObject({ type: 'RUN_FINISHED' });
    expect(JSON.stringify(got.at(-1))).not.toContain('incomplete'); // not cut, so the end is not marked
  });

  it('a client following a run past the limit still gets its final message', async () => {
    const r = await limitRuntime(4);
    const ran = await r.chat.run({ prompt: 'hi' });
    const had = (await r.runtime.getThreadSnapshot(ran.threadId))!.messages.at(-1)!.id; // the user's turn

    const gen = r.runtime.events.follow(ran.threadId, { lastMessageId: had });
    const reading = readUntil(gen, endsWithSnapshot);
    // Run once the follow is listening, so it reads the stream live.
    while (r.bus.subscribers(ran.threadId) === 0) await new Promise((resolve) => setTimeout(resolve, 1));
    await r.runtime.worker.handleJob(r.queue.items.shift()!);
    const frames = await reading;

    const streamed = frames.flatMap((f) => (f.kind === 'stream' ? [f.item] : []));
    // It read the stream live, from its start.
    expect(streamed[0]).toMatchObject({ type: 'RUN_STARTED' });
    expect(streamed.map((i) => i.type)).toContain('TOOL_CALL_START');
    // The final text never reached the stream.
    expect(JSON.stringify(streamed)).not.toContain('the final answer');
    // The incomplete end comes before the SNAPSHOT.
    expect(streamed.at(-1)).toMatchObject({ type: 'RUN_FINISHED', incomplete: true });
    const last = frames.at(-1)!;
    if (last.kind !== 'snapshot') throw new Error('no snapshot');
    expect(last.snapshot.thread.state).toBe('COMPLETED');
    const message = last.snapshot.messages.at(-1)!;
    expect(message.role).toBe('assistant');
    expect(JSON.stringify(message.content)).toContain('the final answer');
    expect(last.snapshot.messages[0]!.id).not.toBe(had); // only messages after the client's last
    // A cut stream's snapshot keeps only its end.
    expect(last.snapshot.stream?.items.map((i) => i.type)).toEqual(['RUN_FINISHED']);
  });

  it('a client that reconnects after the cut end gets the SNAPSHOT too', async () => {
    const r = await limitRuntime(4);
    const ran = await r.chat.run({ prompt: 'hi' });
    await r.runtime.worker.handleJob(r.queue.items.shift()!);
    const got = await items(r.streams, `${ran.runId}:1`);

    const gen = r.runtime.events.follow(ran.threadId, {
      cursor: { seq: 0, streamId: `${ran.runId}:1`, offset: got[1]!.offset },
    });
    const frames = await readUntil(gen, endsWithSnapshot);
    const last = frames.at(-1)!;
    if (last.kind !== 'snapshot') throw new Error('no snapshot');
    expect(JSON.stringify(last.snapshot.messages)).toContain('the final answer');
  });
});

describe('stream limit, reconnects and the sweep', () => {
  it('a client that dropped right after the cut end gets the SNAPSHOT on reconnect', async () => {
    const r = await limitRuntime(4);
    const ran = await r.chat.run({ prompt: 'hi' });
    await r.runtime.worker.handleJob(r.queue.items.shift()!);
    const got = await items(r.streams, `${ran.runId}:1`);

    const gen = r.runtime.events.follow(ran.threadId, {
      cursor: { seq: 0, streamId: `${ran.runId}:1`, offset: got.at(-1)!.offset }, // the end item
    });
    // The SNAPSHOT is the first frame.
    const first = await nextFrame(gen);
    if (first.kind !== 'snapshot') throw new Error('no snapshot');
    expect(JSON.stringify(first.snapshot.messages)).toContain('the final answer');
    // The thread events the snapshot holds are not sent again: the next
    // frame is the next segment's start, after the snapshot's last seq.
    await openSegment(r.runtime.ports(), ran.threadId, 'run2');
    const next = await nextFrame(gen);
    if (next.kind !== 'thread') throw new Error(`want a thread frame, got ${next.kind}`);
    expect(next.event.type).toBe('RUN_STARTED');
    expect(next.event.seq).toBeGreaterThan(first.snapshot.lastEventSeq);
    await gen.return(undefined as never);
  });

  it('a reconnect at the cut end reads on from the next segment the SNAPSHOT names', async () => {
    const r = await limitRuntime(4);
    const ran = await r.chat.run({ prompt: 'hi' });
    await r.runtime.worker.handleJob(r.queue.items.shift()!);
    const cutEnd = (await items(r.streams, `${ran.runId}:1`)).at(-1)!;
    // The next segment starts. The client saw its start notice, so its
    // seq is past it, then dropped before any item of the new stream.
    const seg = (await openSegment(r.runtime.ports(), ran.threadId, 'run2'))!;
    await seg.push([{ type: 'TEXT_MESSAGE_START', messageId: 'm2', role: 'assistant' }]);
    const seq = (await r.runtime.events.since(ran.threadId, -1)).at(-1)!.seq;

    const gen = r.runtime.events.follow(ran.threadId, {
      cursor: { seq, streamId: `${ran.runId}:1`, offset: cutEnd.offset },
    });
    const first = await nextFrame(gen);
    if (first.kind !== 'snapshot') throw new Error('no snapshot');
    expect(JSON.stringify(first.snapshot.messages)).toContain('the final answer');
    expect(first.snapshot.stream?.streamId).toBe('run2:1');
    // New items of the next segment come live.
    await seg.push([{ type: 'TEXT_MESSAGE_CONTENT', messageId: 'm2', delta: 'live' }]);
    expect(await nextFrame(gen)).toMatchObject({
      kind: 'stream', streamId: 'run2:1', item: { type: 'TEXT_MESSAGE_CONTENT', delta: 'live' },
    });
    await gen.return(undefined as never);
  });

  it('a stream the sweep closes for a dead worker ends incomplete', async () => {
    const r = await limitRuntime(1000);
    const deps = r.runtime.ports();
    const seg = (await openSegment(deps, 't1', 'run1'))!;
    await seg.push([{ type: 'TEXT_MESSAGE_START', messageId: 'm1', role: 'assistant' }]);
    await closeLostSegment(deps, 't1', 'run1', 'worker died');
    const got = await items(r.streams, 'run1:1');
    // It may have lost events, so it says it is incomplete.
    expect(got.at(-1)).toMatchObject({ type: 'RUN_ERROR', status: 'lost', error: 'worker died', incomplete: true });
  });
});

describe('after a cut', () => {
  it('a client reading the cut stream follows the next segment live, when it started before the SNAPSHOT', async () => {
    const r = await limitRuntime(4);
    const ran = await r.chat.run({ prompt: 'hi' });
    await r.runtime.worker.handleJob(r.queue.items.shift()!);
    const got = await items(r.streams, `${ran.runId}:1`);
    // The next segment (a queued message, say) starts before the client
    // reaches the cut end, so the SNAPSHOT names its stream.
    const seg = (await openSegment(r.runtime.ports(), ran.threadId, 'run2'))!;
    await seg.push([{ type: 'TEXT_MESSAGE_START', messageId: 'm2', role: 'assistant' }]);
    const seq = (await r.runtime.events.since(ran.threadId, -1)).at(-1)!.seq;

    // The client is still reading the cut stream, before its end.
    const gen = r.runtime.events.follow(ran.threadId, {
      cursor: { seq, streamId: `${ran.runId}:1`, offset: got[1]!.offset },
    });
    const frames: FollowFrame[] = [];
    while (frames.at(-1)?.kind !== 'snapshot') frames.push(await nextFrame(gen));
    const snap = frames.at(-1)!;
    if (snap.kind !== 'snapshot') throw new Error('no snapshot');
    expect(snap.snapshot.stream?.streamId).toBe('run2:1');
    // The next segment's new items come live.
    await seg.push([{ type: 'TEXT_MESSAGE_CONTENT', messageId: 'm2', delta: 'live' }]);
    expect(await nextFrame(gen)).toMatchObject({
      kind: 'stream', streamId: 'run2:1', item: { type: 'TEXT_MESSAGE_CONTENT', delta: 'live' },
    });
    await gen.return(undefined as never);
  });

  it("an app's events after a cut go on the bus", async () => {
    const r = await limitRuntime(2);
    const deps = r.runtime.ports();
    const seen: string[] = [];
    await r.bus.subscribe('t1', (e) => void seen.push(e.type));
    const seg = (await openSegment(deps, 't1', 'run1'))!; // RUN_STARTED: 1 item
    await r.runtime.events.publishEvent('t1', 'APP_BEFORE', { n: 1 }); // 2 items: on the stream
    await seg.push([
      { type: 'TEXT_MESSAGE_START', messageId: 'm1', role: 'assistant' },
      { type: 'CUSTOM', name: 'APP_IN_REFUSED_BATCH', value: { n: 2 } },
    ]); // refused: the stream is cut
    expect(seg.cut).toBe(true);
    await r.runtime.events.publishEvent('t1', 'APP_AFTER', { n: 3 });
    await seg.flush();

    expect(seen.filter((t) => t.startsWith('APP_'))).toEqual(['APP_IN_REFUSED_BATCH', 'APP_AFTER']);
    const got = await items(r.streams, 'run1:1');
    expect(got.map((i) => i.type)).toEqual(['RUN_STARTED', 'CUSTOM']); // APP_BEFORE only
  });

  it('a bus handler that publishes again after a cut does not hang, and the order holds', async () => {
    const r = await limitRuntime(1);
    const seen: string[] = [];
    await r.bus.subscribe('t1', (e) => {
      if (!e.type.startsWith('APP_')) return;
      seen.push(e.type);
      // An app that answers one event with another, from its handler.
      if (e.type === 'APP_X') void r.runtime.events.publishEvent('t1', 'APP_REPLY', {});
    });
    const seg = (await openSegment(r.runtime.ports(), 't1', 'run1'))!; // RUN_STARTED: the 1 item
    await seg.push([{ type: 'TEXT_MESSAGE_START', messageId: 'm1', role: 'assistant' }]); // refused: cut
    expect(seg.cut).toBe(true);
    const done = (async () => {
      await r.runtime.events.publishEvent('t1', 'APP_X', {});
      await r.runtime.events.publishEvent('t1', 'APP_Y', {});
      await seg.flush();
    })();
    const late = new Promise((_, reject) => setTimeout(() => reject(new Error('hung')), 1000));
    await Promise.race([done, late]);
    expect(seen).toEqual(['APP_X', 'APP_REPLY', 'APP_Y']);
  });

  it('a client gets the SNAPSHOT when the next segment starts before the cut end item is read', async () => {
    const r = await limitRuntime(4);
    const ran = await r.chat.run({ prompt: 'hi' });
    await r.runtime.worker.handleJob(r.queue.items.shift()!);
    const got = await items(r.streams, `${ran.runId}:1`);
    r.streams.holdEndOf = `${ran.runId}:1`; // its end is stored, but the reader has not got it
    const ended = (await r.runtime.events.since(ran.threadId, -1)).find((e) => e.type === 'RUN_ENDED')!;
    const seg = (await openSegment(r.runtime.ports(), ran.threadId, 'run2'))!; // the next segment starts

    // The client is reading the cut stream; the record follow is before its RUN_ENDED.
    const gen = r.runtime.events.follow(ran.threadId, {
      cursor: { seq: ended.seq - 1, streamId: `${ran.runId}:1`, offset: got[1]!.offset },
    });
    const frames: FollowFrame[] = [];
    while (frames.at(-1)?.kind !== 'snapshot') frames.push(await nextFrame(gen));
    const snap = frames.at(-1)!;
    if (snap.kind !== 'snapshot') throw new Error('no snapshot');
    expect(JSON.stringify(snap.snapshot.messages)).toContain('the final answer');
    expect(snap.snapshot.stream?.streamId).toBe('run2:1');
    // Then the next segment, live.
    await seg.push([{ type: 'TEXT_MESSAGE_CONTENT', messageId: 'm2', delta: 'live' }]);
    expect(await nextFrame(gen)).toMatchObject({ kind: 'stream', streamId: 'run2:1', item: { delta: 'live' } });
    await gen.return(undefined as never);
  });

  it("a cut segment's app events go on the bus before its RUN_ENDED, even when the bus is slow", async () => {
    const r = await limitRuntime(1);
    const seen: string[] = [];
    await r.bus.subscribe('t1', (e) => void seen.push(e.type));
    const publish = r.bus.publish.bind(r.bus);
    r.bus.publish = async (threadId, event) => {
      if (event.type === 'APP_SLOW') await new Promise((resolve) => setTimeout(resolve, 30));
      return publish(threadId, event);
    };
    const seg = (await openSegment(r.runtime.ports(), 't1', 'run1'))!; // RUN_STARTED: the 1 item
    await seg.push([{ type: 'TEXT_MESSAGE_START', messageId: 'm1', role: 'assistant' }]); // refused: cut
    void r.runtime.events.publishEvent('t1', 'APP_SLOW', {}); // still being sent when the segment closes
    await seg.close({ type: 'RUN_FINISHED', status: 'finished' });
    expect(seen.filter((t) => t === 'APP_SLOW' || t === 'RUN_ENDED')).toEqual(['APP_SLOW', 'RUN_ENDED']);
  });

  it("a run's onSettle event after a cut reaches the client", async () => {
    const r = await limitRuntime(4);
    const settler = r.runtime.createStreamTextAgent({
      name: 'settler', model: 'gpt-4o',
      tools: { lookup: agentTool({ inputSchema: z.object({ q: z.string() }), execute: async () => 'ok' }) },
      onSettle: async (info) => {
        await r.runtime.events.publishEvent(info.threadId, 'APP_RUN_SETTLED', { state: info.state });
      },
    });
    const ran = await settler.run({ prompt: 'hi' });
    const seen: Array<{ type: string; payload: unknown }> = [];
    await r.bus.subscribe(ran.threadId, (e) => void seen.push({ type: e.type, payload: e.payload }));
    await r.runtime.worker.handleJob(r.queue.items.shift()!);

    const got = await items(r.streams, `${ran.runId}:1`);
    expect(got.at(-1)).toMatchObject({ incomplete: true }); // the stream was cut
    expect(seen.find((e) => e.type === 'APP_RUN_SETTLED')?.payload).toEqual({ state: 'COMPLETED' });
  });
});

describe('chunk batcher', () => {
  async function batch(...chunks: unknown[]) {
    const out: unknown[] = [];
    const b = new ChunkBatcher(async (c) => void out.push(c));
    for (const c of chunks) void b.push(c);
    await b.flush();
    return out;
  }
  const argsDelta = (id: string, delta: string) =>
    ({ type: 'tool-call-delta', toolCallId: id, toolName: 'write', argsTextDelta: delta });

  it('merges tool-call deltas of one call', async () => {
    expect(await batch(
      { type: 'tool-call-streaming-start', toolCallId: 'c1', toolName: 'write' },
      argsDelta('c1', '{"pa'), argsDelta('c1', 'th":"a'), argsDelta('c1', '.txt"}'),
      argsDelta('c2', '{}'),
      { type: 'text-delta', textDelta: 'Do' }, { type: 'text-delta', textDelta: 'ne' },
    )).toEqual([
      { type: 'tool-call-streaming-start', toolCallId: 'c1', toolName: 'write' },
      argsDelta('c1', '{"path":"a.txt"}'),
      argsDelta('c2', '{}'),
      { type: 'text-delta', textDelta: 'Done' },
    ]);
  });

  it('another chunk sends the held delta first', async () => {
    const call = { type: 'tool-call', toolCallId: 'c1', toolName: 'write', args: { a: 1 } };
    expect(await batch(argsDelta('c1', '{"a":'), argsDelta('c1', '1}'), call, argsDelta('c1', 'x'))).toEqual([
      argsDelta('c1', '{"a":1}'),
      call,
      argsDelta('c1', 'x'),
    ]);
  });
});
