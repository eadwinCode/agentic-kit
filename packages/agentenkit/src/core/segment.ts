import type { RuntimePorts } from '../ports/runtime.js';
import { StreamFullError, type RunStreams } from '../ports/streams.js';
import { THREAD_KEY_TTL_SECONDS } from './keys.js';
import { publish } from './publish.js';
import { streamIdOf, type StreamEnd, type StreamEvent } from './stream-events.js';
import type { AgentEvent } from './types.js';

/** The worker's side of a run stream: one per segment, open from pickup to
 *  the segment's end. Everything published on the thread while it is open
 *  is turned into typed stream events here (see forward), so the engine
 *  keeps calling `publish` and only opens and closes the segment.
 *
 *  Events are appended together: they wait up to `streamFlushMs`, or until
 *  `streamFlushEvents` are waiting. A step end, a tool result, a park and a
 *  close go out at once. A failed append is logged, never thrown: the stream
 *  is delivery, and the run's messages are saved either way. Most failures
 *  drop that batch only. A full stream (StreamFullError) can take no more,
 *  so the segment writes nothing more but its end, and the end says the
 *  stream is incomplete, so a reader knows to read the saved thread instead
 *  (see followThread). An app's own events it can not take go on the bus
 *  instead. The Go runtime does the same (core/segment.go). */

/** The segment counter: each pickup of a run takes the next number, so a
 *  retry or a resume gets a stream of its own. */
export const segmentKey = (runId: string) => `agent:segment:${runId}`;

/** Open segments by thread, per RunStreams, so two runtimes in one process
 *  never see each other's. */
const open = new WeakMap<RunStreams, Map<string, SegmentStream>>();

/** The segment this process has open on a thread, if any. */
export function activeSegment(deps: RuntimePorts, threadId: string): SegmentStream | undefined {
  return deps.streams ? open.get(deps.streams)?.get(threadId) : undefined;
}

/** Events that go out at once rather than wait for the window. */
const IMMEDIATE = new Set([
  'RUN_STARTED', 'TOOL_CALL_RESULT', 'STEP_FINISHED', 'STEP_INTERRUPTED', 'INPUT_REQUIRED', 'SUBAGENT_FINISHED',
]);

const immediate = (e: StreamEvent): boolean =>
  IMMEDIATE.has(e.type) || (e.type === 'SUBAGENT_EVENT' && immediate(e.event));

/** The text, reasoning and tool calls one agent has open in the stream. */
interface Blocks {
  text?: string;
  reasoning?: string;
  tools: Set<string>;
}

/** Opens the segment's stream and says RUN_STARTED on it. Null when the
 *  runtime has no streams, or the open failed (logged): the run goes on
 *  without a stream. */
export async function openSegment(
  deps: RuntimePorts,
  threadId: string,
  runId: string | undefined,
): Promise<SegmentStream | null> {
  if (!deps.streams || !runId) return null;
  try {
    const segment = await deps.kv.incrWithExpiry(segmentKey(runId), THREAD_KEY_TTL_SECONDS);
    const streamId = streamIdOf(runId, segment);
    await deps.streams.open(streamId, { threadId, runId }, deps.config.streamTtlMs);
    const seg = new SegmentStream(deps, deps.streams, threadId, runId, segment, streamId);
    let byThread = open.get(deps.streams);
    if (!byThread) {
      byThread = new Map();
      open.set(deps.streams, byThread);
    }
    byThread.set(threadId, seg);
    await seg.push([{ type: 'RUN_STARTED', threadId, runId, streamId, segment }]);
    // The thread record says which stream is open, so a tab that opens the
    // thread finds it.
    await publish(deps, threadId, 'RUN_STARTED', { runId, streamId, segment }, runId);
    return seg;
  } catch (err) {
    (deps.log ?? console).error('run stream not opened', { threadId, runId, err });
    return null;
  }
}

/** Closes a segment's stream that its worker could not: the sweep's end for
 *  a run whose worker died. A stream that is already closed or gone is left
 *  as it is. */
export async function closeLostSegment(
  deps: RuntimePorts,
  threadId: string,
  runId: string,
  error: string,
): Promise<void> {
  if (!deps.streams) return;
  const segment = Number(await deps.kv.get(segmentKey(runId)));
  if (!segment) return;
  const streamId = streamIdOf(runId, segment);
  const snap = await deps.streams.snapshot(streamId).catch(() => null);
  if (!snap || snap.end) return; // gone, or its worker closed it after all
  // Incomplete: the worker died, so events it had not appended yet are
  // lost, and it may have cut the stream before (it kept that in memory). A
  // reader takes the saved thread instead.
  await deps.streams
    .close(streamId, { type: 'RUN_ERROR', status: 'lost', error, incomplete: true }, deps.config.streamGraceMs)
    .catch(() => undefined);
  await publish(deps, threadId, 'RUN_ENDED', { runId, streamId, segment, status: 'lost', error, incomplete: true }, runId);
}

export class SegmentStream {
  private buf: StreamEvent[] = [];
  private timer?: ReturnType<typeof setTimeout>;
  private chain: Promise<void> = Promise.resolve();
  private ended = false;
  /** Set once the stream was full: nothing more is appended (an app's own
   *  events go on the bus instead), and the end item says the stream is
   *  incomplete. */
  private isCut = false;
  /** An app's events a cut stream could not take, in order, and whether
   *  one caller is sending them (see drainBus). */
  private readonly toBus: AgentEvent[] = [];
  private draining: Promise<void> | null = null;
  private readonly agents = new Map<string, Blocks>();
  private ids = 0;
  /** A one-shot agent's final text, carried on RUN_FINISHED. */
  oneShotText?: string;

  constructor(
    private readonly deps: RuntimePorts,
    private readonly streams: RunStreams,
    readonly threadId: string,
    readonly runId: string,
    readonly segment: number,
    readonly streamId: string,
  ) {}

  get closed(): boolean {
    return this.ended;
  }

  /** Queue an app's own events that a cut stream can not take, to go on
   *  the bus instead, as notices, the way they go when no segment is open. The
   *  SNAPSHOT after a cut end brings back the messages, but not these: they
   *  are live only, and an app may count on them (a run settled, a progress
   *  note). The platform's own stream events are dropped: the snapshot has
   *  what they showed. */
  private queueCustom(events: StreamEvent[]): void {
    for (const e of events) {
      if (e.type !== 'CUSTOM') continue;
      this.toBus.push({ threadId: this.threadId, seq: 0, type: e.name, payload: e.value, createdAt: new Date() });
    }
  }

  /** Send the queued app events on the bus, in order. One caller sends at a
   *  time; another, or a bus handler that publishes again, only queues, and
   *  the one sending picks it up. */
  private drainBus(): Promise<void> {
    if (this.draining || this.toBus.length === 0) return Promise.resolve();
    this.draining = (async () => {
      await null; // so `draining` is set before the finally below clears it
      try {
        while (this.toBus.length > 0) {
          const event = this.toBus.shift()!;
          await this.deps.bus.publish(this.threadId, event).catch((err) => {
            (this.deps.log ?? console).error('app event not sent', { streamId: this.streamId, type: event.type, err });
          });
        }
      } finally {
        this.draining = null;
      }
    })();
    return this.draining;
  }

  /** Wait until the queued app events are sent, so they go out before the
   *  segment's RUN_ENDED. It is not for a bus handler: one that waited
   *  here would wait on itself. */
  private async waitBus(): Promise<void> {
    while (this.draining || this.toBus.length > 0) await (this.draining ?? this.drainBus());
  }

  /** Whether the stream was full, so it is missing events. */
  get cut(): boolean {
    return this.isCut;
  }

  /** Queue events; resolves once they are appended when any must go at once. */
  push(events: StreamEvent[]): Promise<void> {
    if (this.ended || events.length === 0) return Promise.resolve();
    if (this.isCut) {
      // A cut stream takes no more; an app's own events go on the bus.
      this.queueCustom(events);
      return this.drainBus();
    }
    this.buf.push(...events);
    const { streamFlushMs, streamFlushEvents } = this.deps.config;
    if (streamFlushMs === 0 || this.buf.length >= streamFlushEvents || events.some(immediate)) {
      return this.flush();
    }
    if (!this.timer) {
      this.timer = setTimeout(() => void this.flush(), streamFlushMs);
      (this.timer as unknown as { unref?: () => void }).unref?.();
    }
    return Promise.resolve();
  }

  /** Append what waits; resolves once everything pushed so far is out. */
  flush(): Promise<void> {
    if (this.timer) clearTimeout(this.timer);
    this.timer = undefined;
    // The batch is taken when its turn comes, as in Go: what is pushed
    // while an append is out waits in buf, so a cut moves it to the bus in
    // order.
    let batch: StreamEvent[] = [];
    this.chain = this.chain
      .then(async () => {
        batch = this.buf.splice(0);
        if (this.isCut) return this.queueCustom(batch);
        if (batch.length > 0) await this.streams.append(this.streamId, batch);
      })
      .catch((err) => {
        const log = this.deps.log ?? console;
        if (err instanceof StreamFullError) {
          this.isCut = true;
          log.error('run stream is full; the stream stops here and its end says it is incomplete', {
            streamId: this.streamId, err,
          });
          // In order: this batch, then what was pushed while it was out.
          this.queueCustom(batch);
          this.queueCustom(this.buf.splice(0));
        } else {
          log.error('run stream events not appended', { streamId: this.streamId, err });
        }
      });
    // The bus sends wait for no append: a bus can run its handlers in the
    // publish call, and a handler that publishes again comes back here.
    return this.chain.then(() => this.drainBus());
  }

  /** End the stream: what is open is ended, what waits is appended, and the
   *  end item goes last. A second close is a no-op. */
  async close(end: StreamEnd): Promise<void> {
    if (this.ended) return;
    const closing: StreamEvent[] = [];
    for (const key of this.agents.keys()) closing.push(...this.endBlocks(key));
    await this.push(closing);
    await this.flush();
    await this.waitBus();
    this.ended = true;
    if (this.isCut) end = { ...end, incomplete: true };
    const byThread = open.get(this.streams);
    if (byThread?.get(this.threadId) === this) byThread.delete(this.threadId);
    await this.streams.close(this.streamId, end, this.deps.config.streamGraceMs).catch((err) => {
      (this.deps.log ?? console).error('run stream not closed', { streamId: this.streamId, err });
    });
    // The thread record says how the segment ended.
    await publish(this.deps, this.threadId, 'RUN_ENDED', {
      runId: this.runId, streamId: this.streamId, segment: this.segment, status: end.status,
      ...(end.type === 'RUN_ERROR' ? { error: end.error } : {}),
      ...(this.isCut ? { incomplete: true } : {}),
    }, this.runId).catch((err) => {
      (this.deps.log ?? console).error('run end not recorded', { streamId: this.streamId, err });
    });
  }

  /** Turn a published event into stream events. `reserved` is whether the
   *  type is one of the platform's; any other is an app's own, and goes out
   *  as CUSTOM. */
  forward(type: string, payload: unknown, reserved: boolean): Promise<void> {
    const p = (payload ?? {}) as Record<string, any>;
    switch (type) {
      case 'CHUNK':
        return this.push(this.mapChunk('', p));
      case 'SUBAGENT_CHUNK': {
        const agentId = String(p.agentId);
        return this.push(this.wrap(agentId, this.mapChunk(agentId, p.chunk ?? {})));
      }
      // The step is saved: the stream's STEP_FINISHED says so, right here,
      // ahead of any park the step raised.
      case 'STEP_COMMITTED': {
        const agentId: string | null = p.agentId ?? null;
        const ending = agentId === null ? this.endBlocks('') : this.wrap(agentId, this.endBlocks(agentId));
        return this.push([
          ...ending,
          {
            type: 'STEP_FINISHED',
            step: Number(p.step ?? 0),
            agentId,
            finishReason: String(p.finishReason ?? ''),
            usage: {
              inputTokens: Number(p.inputTokens ?? 0),
              cachedInputTokens: Number(p.cachedInputTokens ?? 0),
              outputTokens: Number(p.outputTokens ?? 0),
              totalTokens: Number(p.totalTokens ?? 0),
            },
          },
        ]);
      }
      // The step in flight was cut for a steer message: nothing of it is
      // saved, so the main agent's open text and reasoning end here, and the
      // stream says so after them. On the stream, not the bus: a client then
      // drops the step's text with no piece of it still to come.
      case 'STEP_INTERRUPTED':
        return this.push([...this.endBlocks(''), { type: 'STEP_INTERRUPTED', step: Number(p.step ?? 0) }]);
      case 'INPUT_REQUIRED':
      {
        // Through JSON, so a Date goes out as the string every store holds.
        // The placeholder is the run's own business: the stream event has no
        // field for it.
        const { placeholder: _placeholder, ...event } = JSON.parse(JSON.stringify(p));
        return this.push([{ ...event, type: 'INPUT_REQUIRED' }]);
      }
      case 'SUBAGENT_STARTED':
        return this.push([
          { type: 'SUBAGENT_STARTED', subagentId: String(p.agentId), name: String(p.name ?? ''), depth: Number(p.depth ?? 0) },
        ]);
      case 'SUBAGENT_COMPLETED':
      case 'SUBAGENT_FAILED': {
        const agentId = String(p.agentId);
        const failed = type === 'SUBAGENT_FAILED';
        const status = !failed ? 'completed' : p.state === 'CANCELLED' ? 'cancelled' : 'failed';
        return this.push([
          ...this.wrap(agentId, this.endBlocks(agentId)),
          {
            type: 'SUBAGENT_FINISHED',
            subagentId: agentId,
            status,
            ...(failed && p.error !== undefined ? { error: String(p.error) } : {}),
          },
        ]);
      }
      case 'TEXT_RESULT':
        this.oneShotText = typeof p.text === 'string' ? p.text : undefined;
        return Promise.resolve();
      default:
        if (reserved) return Promise.resolve(); // the thread record's, or a notice
        return this.push([{ type: 'CUSTOM', name: type, value: payload ?? null }]);
    }
  }

  private blocks(key: string): Blocks {
    let b = this.agents.get(key);
    if (!b) {
      b = { tools: new Set() };
      this.agents.set(key, b);
    }
    return b;
  }

  private newId(): string {
    return `${this.streamId}:m${++this.ids}`;
  }

  private wrap(agentId: string, events: StreamEvent[]): StreamEvent[] {
    return events.map((event) => ({ type: 'SUBAGENT_EVENT', subagentId: agentId, event }));
  }

  /** End an agent's open text and reasoning. */
  private endBlocks(key: string): StreamEvent[] {
    const b = this.agents.get(key);
    if (!b) return [];
    const out: StreamEvent[] = [];
    if (b.reasoning) out.push({ type: 'REASONING_END', messageId: b.reasoning });
    if (b.text) out.push({ type: 'TEXT_MESSAGE_END', messageId: b.text });
    b.reasoning = undefined;
    b.text = undefined;
    return out;
  }

  /** One SDK stream part as stream events, for one agent ('' the main one). */
  private mapChunk(key: string, c: Record<string, any>): StreamEvent[] {
    const b = this.blocks(key);
    const out: StreamEvent[] = [];
    const startTool = (toolCallId: string, toolName: string) => {
      if (b.tools.has(toolCallId)) return;
      b.tools.add(toolCallId);
      out.push({ type: 'TOOL_CALL_START', toolCallId, toolName });
    };
    switch (c.type) {
      case 'text-delta': {
        if (b.reasoning) {
          out.push({ type: 'REASONING_END', messageId: b.reasoning });
          b.reasoning = undefined;
        }
        if (!b.text) {
          b.text = this.newId();
          out.push({ type: 'TEXT_MESSAGE_START', messageId: b.text, role: 'assistant' });
        }
        out.push({ type: 'TEXT_MESSAGE_CONTENT', messageId: b.text, delta: String(c.textDelta ?? '') });
        break;
      }
      case 'reasoning': {
        if (b.text) {
          out.push({ type: 'TEXT_MESSAGE_END', messageId: b.text });
          b.text = undefined;
        }
        if (!b.reasoning) {
          b.reasoning = this.newId();
          out.push({ type: 'REASONING_START', messageId: b.reasoning });
        }
        out.push({ type: 'REASONING_CONTENT', messageId: b.reasoning, delta: String(c.textDelta ?? '') });
        break;
      }
      case 'tool-call-streaming-start':
        out.push(...this.endBlocks(key));
        startTool(String(c.toolCallId), String(c.toolName));
        break;
      case 'tool-call-delta':
        startTool(String(c.toolCallId), String(c.toolName));
        out.push({ type: 'TOOL_CALL_ARGS', toolCallId: String(c.toolCallId), delta: String(c.argsTextDelta ?? '') });
        break;
      case 'tool-call': {
        out.push(...this.endBlocks(key));
        const toolCallId = String(c.toolCallId);
        startTool(toolCallId, String(c.toolName));
        b.tools.delete(toolCallId);
        let args = c.args;
        if (typeof args === 'string') {
          try { args = JSON.parse(args); } catch { /* left as the string it came as */ }
        }
        out.push({ type: 'TOOL_CALL_END', toolCallId, toolName: String(c.toolName), args: args ?? null });
        break;
      }
      case 'tool-result':
        out.push({
          type: 'TOOL_CALL_RESULT', toolCallId: String(c.toolCallId), toolName: String(c.toolName), result: c.result ?? null,
        });
        break;
      case 'source':
        out.push({ type: 'SOURCE', source: c.source ?? null });
        break;
    }
    return out;
  }
}
