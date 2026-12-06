import { describe, expect, it } from 'bun:test';
import { existsSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import { simulateReadableStream, tool } from 'ai';
import { z } from 'zod';
import type { LanguageModelV1StreamPart } from './v1-mock.js';
import { MockLanguageModelV1 } from './v1-mock.js';
import { setupAgentCore } from '../src/runtime.js';
import { MemoryAdminStore } from '../src/admin/memory.js';
import { MemoryBus, MemoryKv, MemoryQueue, MemoryRunStreams, MemoryStorage } from '../src/adapters/memory.js';
import { streamIdOf } from '../src/core/stream-events.js';
import { markRequiresConfirmation } from '../src/core/engine.js';
import { parkForInput, STEER_DETACH_MARKER, STEER_SKIP_MARKER, type PendingHitl } from '../src/core/hitl.js';
import { steerDecision, type InboxItem } from '../src/core/inbox.js';
import { parkResultText } from '../src/core/messages.js';
import { toModelMessage } from '../src/core/sdk.js';
import { resolveConfig, type AgentConfig, type RunJob } from '../src/core/types.js';
import { runLoop, Steering } from '../src/core/loop.js';
import { RunLedger } from '../src/core/usage.js';
import { RunLockLostError } from '../src/core/lease.js';
import { attemptsKey, counterScope, inboxClaimKey } from '../src/core/keys.js';

// Run steering: a message sent to a run that is already working (queue and
// interrupt), and parks a run detaches so the user can keep talking. The
// same cases run in the Go package.

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const finish = (reason: string) =>
  ({ type: 'finish', finishReason: reason, usage: { promptTokens: 10, completionTokens: 5 } }) as LanguageModelV1StreamPart;
const call = (id: string, name: string, args: unknown = {}) =>
  ({ type: 'tool-call', toolCallType: 'function', toolCallId: id, toolName: name, args: JSON.stringify(args) }) as LanguageModelV1StreamPart;
const say = (text: string) => ({ type: 'text-delta', textDelta: text }) as LanguageModelV1StreamPart;
const abortError = () => Object.assign(new Error('aborted'), { name: 'AbortError' });

interface Step {
  chunks?: LanguageModelV1StreamPart[];
  /** The call waits for this before it answers. */
  gate?: Promise<void>;
  /** The call streams this text and then never ends, until it is cut. */
  hang?: string;
}

/** A model that plays one step per call, can hold a call open, and keeps
 *  every prompt it was sent. */
function scripted(steps: Step[]) {
  const prompts: any[][] = [];
  const waiters: Array<{ n: number; resolve: () => void }> = [];
  const model = new MockLanguageModelV1({
    provider: 'mock',
    modelId: 'mock',
    doStream: async ({ prompt, abortSignal }: any) => {
      prompts.push(prompt);
      for (const w of waiters) if (prompts.length >= w.n) w.resolve();
      const s = steps[Math.min(prompts.length - 1, steps.length - 1)]!;
      if (s.hang !== undefined) {
        const text = s.hang;
        return {
          stream: new ReadableStream({
            start(c) {
              if (text) c.enqueue(say(text));
              abortSignal?.addEventListener('abort', () => c.error(abortError()));
            },
          }),
          rawCall: { rawPrompt: null, rawSettings: {} },
        };
      }
      if (s.gate) {
        await new Promise<void>((resolve, reject) => {
          s.gate!.then(resolve);
          abortSignal?.addEventListener('abort', () => reject(abortError()));
        });
      }
      return {
        stream: simulateReadableStream({ chunks: s.chunks ?? [say('ok'), finish('stop')] }),
        rawCall: { rawPrompt: null, rawSettings: {} },
      };
    },
  });
  /** Resolves once the model has been called `n` times. */
  const untilCall = (n: number) =>
    new Promise<void>((resolve) => (prompts.length >= n ? resolve() : waiters.push({ n, resolve })));
  return { model, prompts, untilCall };
}

/** A gate a test opens by hand. */
function gate() {
  let open!: () => void;
  const p = new Promise<void>((r) => (open = r));
  return { p, open };
}

/** One prompt as lines: "role: text" per text part, "tool: id" per result. */
function lines(prompt: any[]): string[] {
  const out: string[] = [];
  for (const m of prompt) {
    if (m.role === 'system') continue;
    if (typeof m.content === 'string') {
      out.push(`${m.role}: ${m.content}`);
      continue;
    }
    for (const p of m.content ?? []) {
      if (p.type === 'text') out.push(`${m.role}: ${p.text}`);
      if (p.type === 'tool-call') out.push(`call: ${p.toolCallId}`);
      if (p.type === 'tool-result') out.push(`tool: ${p.toolCallId}`);
    }
  }
  return out;
}

async function setup(steps: Step[], config: Partial<AgentConfig> = {}, extraTools: Record<string, any> = {}) {
  const s = scripted(steps);
  const storage = new MemoryStorage();
  const bus = new MemoryBus();
  const queue = new MemoryQueue();
  const kv = new MemoryKv();
  const admin = new MemoryAdminStore();
  const streams = new MemoryRunStreams();
  const runtime = await setupAgentCore({
    storage, bus, queue, kv, admin, streams,
    resolveModel: () => ({ instance: () => s.model, contextWindow: 128_000 }),
    config: resolveConfig({ stopPollMs: 10, runRetryBackoffMs: 1, ...config }),
  });
  const sent: string[] = [];
  const resumed: unknown[] = [];
  const hooks: { onSettle?: () => Promise<void> } = {};
  const chat = runtime.createStreamTextAgent({
    name: 'chat',
    model: 'gpt-4o',
    onSettle: async () => {
      await hooks.onSettle?.();
    },
    tools: {
      send: markRequiresConfirmation(
        tool({ inputSchema: z.object({}), execute: async () => { sent.push('sent'); return { sent: true }; } }),
      ),
      lookup: tool({ inputSchema: z.object({}), execute: async () => ({ found: 42 }) }),
      // A job tool: it starts the job and parks, detachable. Resumed, it
      // returns what the job's answer carries.
      render: tool({
        inputSchema: z.object({ jobId: z.string(), ttlMs: z.number().optional() }),
        execute: async ({ jobId, ttlMs }, opts: any) => {
          if (opts.approval) {
            resumed.push(opts.approval.payload);
            return opts.approval.payload;
          }
          throw parkForInput({ reason: 'job', payload: { jobId }, detachable: true, ...(ttlMs ? { ttlMs } : {}) });
        },
      }),
      ...extraTools,
    },
  });
  /** Run the next job of a kind (any kind when none is given). */
  const next = async (kind?: RunJob['kind'] | 'dispatch') => {
    const i = queue.items.findIndex((j) => kind === undefined || (kind === 'dispatch' ? !j.kind : j.kind === kind));
    if (i < 0) throw new Error(`no ${kind ?? ''} job queued`);
    const [job] = queue.items.splice(i, 1);
    queue.delays.splice(i, 1);
    await runtime.worker.handleJob(job!);
  };
  /** Run every waiting job that is not a park's delayed expiry. */
  const drain = async () => {
    for (let n = 0; n < 20; n++) {
      const i = queue.items.findIndex((j) => j.kind !== 'expiry');
      if (i < 0) return;
      const [job] = queue.items.splice(i, 1);
      queue.delays.splice(i, 1);
      await runtime.worker.handleJob(job!);
    }
  };
  const state = async (threadId: string) => (await storage.threads.get(threadId))!.state;
  const record = async (threadId: string, type: string) =>
    (await storage.events.list(threadId, { types: [type] })).map((e) => e.payload as any);
  const notices = (threadId: string, type: string) =>
    bus.published.filter((e) => e.threadId === threadId && e.type === type).map((e) => e.payload as any);
  const rows = (threadId: string) => storage.messages.store.get(threadId)!.filter((m) => m.agentId === null);
  /** The item types of one segment's run stream, in order. */
  const streamTypes = async (runId: string, segment: number) =>
    ((await streams.snapshot(streamIdOf(runId, segment)))?.items ?? []).map((i) => i.type);
  /** How many steps of a run were cut, from its first few segments' streams. */
  const cuts = async (runId: string) => {
    let n = 0;
    for (let seg = 1; seg <= 4; seg++) n += (await streamTypes(runId, seg)).filter((t) => t === 'STEP_INTERRUPTED').length;
    return n;
  };
  return {
    ...s, runtime, chat, storage, bus, queue, kv, admin, sent, resumed, hooks, next, drain, state, record, notices, rows,
    streamTypes, cuts,
  };
}

/** The next append of an event of this type fails. */
function failOnce(r: Awaited<ReturnType<typeof setup>>, type: string) {
  const append = r.storage.events.append.bind(r.storage.events);
  let failed = false;
  r.storage.events.append = (async (threadId: string, e: any) => {
    if (!failed && e.type === type) {
      failed = true;
      throw new Error('store down');
    }
    return append(threadId, e);
  }) as typeof r.storage.events.append;
}

/** A run parked on one detachable job park, j1. */
async function parkedOnOne(config: Partial<AgentConfig> = {}) {
  const r = await setup([
    { chunks: [call('j1', 'render', { jobId: '1' }), finish('tool-calls')] },
    { chunks: [say('ok'), finish('stop')] },
  ], config);
  const ran = await r.chat.run({ prompt: 'render' });
  await r.next('dispatch');
  expect(await r.state(ran.threadId)).toBe('WAITING_FOR_INPUT');
  return { r, ran };
}

describe('steering, queue mode', () => {
  it('a message sent while a step runs is taken at the next step boundary', async () => {
    const g = gate();
    const r = await setup([
      { gate: g.p, chunks: [call('c1', 'lookup'), finish('tool-calls')] },
      { chunks: [say('done'), finish('stop')] },
    ]);
    const ran = await r.chat.run({ prompt: 'go' });
    const working = r.next('dispatch');
    await r.untilCall(1);
    const steered = await r.chat.steer({ threadId: ran.threadId, prompt: 'also this' });
    expect(steered.accepted).toBe(true);
    expect(steered.runId).toBe(ran.runId);
    expect(steered.mode).toBe('queue');
    g.open();
    await working;
    await r.drain();

    expect(r.prompts).toHaveLength(2);
    // After the step's tool result, before the next call.
    expect(lines(r.prompts[1]!).slice(-3)).toEqual(['call: c1', 'tool: c1', 'user: also this']);
    const queued = await r.record(ran.threadId, 'MESSAGE_QUEUED');
    const taken = await r.record(ran.threadId, 'MESSAGE_STEERED');
    expect(queued).toHaveLength(1);
    expect(taken).toHaveLength(1);
    expect(taken[0].messageId).toBe(steered.messageId);
    expect(taken[0].runId).toBe(ran.runId);
    expect(taken[0].historyMessageId).toBeTruthy();
    expect(await r.state(ran.threadId)).toBe('COMPLETED');
    expect(await r.admin.runs.listByThread(ran.threadId)).toHaveLength(1);
  });

  it('a message taken after a final answer keeps the run going', async () => {
    const g = gate();
    const r = await setup([
      { gate: g.p, chunks: [say('first'), finish('stop')] },
      { chunks: [say('second'), finish('stop')] },
    ]);
    const ran = await r.chat.run({ prompt: 'go' });
    const working = r.next('dispatch');
    await r.untilCall(1);
    await r.chat.steer({ threadId: ran.threadId, prompt: 'one more thing' });
    g.open();
    await working;
    await r.drain();

    expect(r.prompts).toHaveLength(2);
    expect(lines(r.prompts[1]!).slice(-2)).toEqual(['assistant: first', 'user: one more thing']);
    expect(await r.state(ran.threadId)).toBe('COMPLETED');
    expect(await r.admin.runs.listByThread(ran.threadId)).toHaveLength(1);
  });

  it('a message sent while the run is queued goes with the first step', async () => {
    const r = await setup([{ chunks: [say('both'), finish('stop')] }]);
    const ran = await r.chat.run({ prompt: 'go' });
    expect((await r.chat.steer({ threadId: ran.threadId, prompt: 'and this' })).accepted).toBe(true);
    await r.next('dispatch');
    await r.drain();
    expect(r.prompts).toHaveLength(1);
    expect(lines(r.prompts[0]!)).toEqual(['user: go', 'user: and this']);
    expect(await r.state(ran.threadId)).toBe('COMPLETED');
  });

  it('a resend with the same clientMessageId is a no-op', async () => {
    const r = await setup([{}]);
    const ran = await r.chat.run({ prompt: 'go' });
    const a = await r.chat.steer({ threadId: ran.threadId, prompt: 'x', clientMessageId: 'c-1' });
    const jobs = r.queue.items.length;
    const b = await r.chat.steer({ threadId: ran.threadId, prompt: 'x', clientMessageId: 'c-1' });
    expect(b.accepted).toBe(true);
    expect(b.messageId).toBe(a.messageId);
    expect(r.queue.items).toHaveLength(jobs); // no second poke
    expect(await r.record(ran.threadId, 'MESSAGE_QUEUED')).toHaveLength(1);
  });

  it('a steer on an idle thread is refused; run with ifActive steers', async () => {
    const r = await setup([{}]);
    const first = await r.chat.run({ prompt: 'go' });
    await r.drain();
    const idle = await r.chat.steer({ threadId: first.threadId, prompt: 'late' });
    expect(idle).toMatchObject({ accepted: false, reason: 'no_active_run' });
    expect(idle.error).toBe('No active run on this thread; send it with Run');

    const second = await r.chat.run({ threadId: first.threadId, prompt: 'again' });
    const viaRun = await r.chat.run({ threadId: first.threadId, prompt: 'more', ifActive: 'queue' });
    expect(viaRun.accepted).toBe(true);
    expect(viaRun.steered).toBe(true);
    expect(viaRun.messageId).toBeTruthy();
    expect(viaRun.runId).toBe(second.runId);
    expect(viaRun.state).toBe('QUEUED');

    expect(await r.chat.run({ threadId: first.threadId, prompt: 'x', ifActive: 'later' as any }))
      .toMatchObject({ accepted: false, reason: 'bad_input' });
    expect(await r.chat.run({ threadId: first.threadId, prompt: 'x', ifActive: 'queue', editMessageId: 'm1' }))
      .toMatchObject({ accepted: false, reason: 'active_run' });
    expect(await r.chat.steer({ threadId: first.threadId, prompt: '' }))
      .toMatchObject({ accepted: false, reason: 'bad_input', error: 'A message needs text or an image' });
  });

  it('the inbox cap refuses with inbox_full', async () => {
    const r = await setup([{}], { steerInboxMax: 2 });
    const ran = await r.chat.run({ prompt: 'go' });
    expect((await r.chat.steer({ threadId: ran.threadId, prompt: 'a' })).accepted).toBe(true);
    expect((await r.chat.steer({ threadId: ran.threadId, prompt: 'b' })).accepted).toBe(true);
    const full = await r.chat.steer({ threadId: ran.threadId, prompt: 'c' });
    expect(full).toMatchObject({ accepted: false, reason: 'inbox_full' });
  });

  it('cancelSteer before the take: the message never reaches the model; after the take: refused', async () => {
    const r = await setup([{ chunks: [say('ok'), finish('stop')] }]);
    const ran = await r.chat.run({ prompt: 'go' });
    const gone = await r.chat.steer({ threadId: ran.threadId, prompt: 'never mind' });
    const kept = await r.chat.steer({ threadId: ran.threadId, prompt: 'keep me' });
    expect(await r.chat.cancelSteer({ threadId: ran.threadId, messageId: gone.messageId! })).toEqual({ accepted: true });
    expect(await r.chat.cancelSteer({ threadId: ran.threadId, messageId: gone.messageId! }))
      .toEqual({ accepted: false, error: 'This message was already cancelled' });
    const unqueued = await r.record(ran.threadId, 'MESSAGE_UNQUEUED');
    expect(unqueued).toEqual([{ messageId: gone.messageId, runId: ran.runId, reason: 'cancelled' }]);

    await r.next('dispatch');
    await r.drain();
    expect(lines(r.prompts[0]!)).toEqual(['user: go', 'user: keep me']);
    expect(await r.chat.cancelSteer({ threadId: ran.threadId, messageId: kept.messageId! }))
      .toEqual({ accepted: false, error: 'The run has already taken this message' });
    expect(await r.chat.cancelSteer({ threadId: ran.threadId, messageId: 'nope' }))
      .toEqual({ accepted: false, error: 'Message not found' });
  });

  it('a message that lands after the run\'s last look still gets answered', async () => {
    const r = await setup([
      { chunks: [say('first'), finish('stop')] },
      { chunks: [say('second'), finish('stop')] },
    ]);
    const ran = await r.chat.run({ prompt: 'go' });
    let steered = false;
    // The settle runs after the loop's last take and before the run ends.
    r.hooks.onSettle = async () => {
      if (steered) return;
      steered = true;
      expect((await r.chat.steer({ threadId: ran.threadId, prompt: 'just in time' })).accepted).toBe(true);
    };
    await r.next('dispatch');
    await r.drain();

    expect(r.prompts).toHaveLength(2);
    expect(lines(r.prompts[1]!).slice(-2)).toEqual(['assistant: first', 'user: just in time']);
    const runs = await r.admin.runs.listByThread(ran.threadId);
    expect(runs).toHaveLength(2); // a new run, started from the inbox
    const taken = await r.record(ran.threadId, 'MESSAGE_STEERED');
    expect(taken).toHaveLength(1);
    expect(taken[0].runId).not.toBe(ran.runId);
    expect(await r.state(ran.threadId)).toBe('COMPLETED');
  });

  it('stop unqueues the messages still waiting', async () => {
    const r = await setup([{}]);
    const ran = await r.chat.run({ prompt: 'go' });
    const s = await r.chat.steer({ threadId: ran.threadId, prompt: 'x' });
    expect((await r.chat.stop(ran.threadId)).accepted).toBe(true);
    expect(await r.record(ran.threadId, 'MESSAGE_UNQUEUED'))
      .toEqual([{ messageId: s.messageId, runId: ran.runId, reason: 'stopped' }]);
  });

  it('a billing refusal at the steer stage', async () => {
    const stages: string[] = [];
    const r = await setup([{}], {
      billingPreCheck: async (c) => {
        stages.push(c.stage);
        return c.stage === 'steer' ? { ok: false, error: 'No credits left' } : { ok: true };
      },
    });
    const ran = await r.chat.run({ prompt: 'go' });
    const refused = await r.chat.steer({ threadId: ran.threadId, prompt: 'x' });
    expect(refused).toMatchObject({ accepted: false, reason: 'billing', error: 'No credits left' });
    expect(stages).toEqual(['dispatch', 'steer']);
    expect(r.notices(ran.threadId, 'RUN_REFUSED')).toEqual([{ reason: 'billing', error: 'No credits left' }]);
    expect(await r.record(ran.threadId, 'MESSAGE_QUEUED')).toHaveLength(0);
  });
});

describe('steering, interrupt mode', () => {
  it('cuts the call in flight; nothing of it is saved and the run goes on', async () => {
    const r = await setup([
      { hang: 'half an answ' },
      { chunks: [say('new answer'), finish('stop')] },
    ]);
    const ran = await r.chat.run({ prompt: 'go' });
    const working = r.next('dispatch');
    await r.untilCall(1);
    await sleep(30); // the partial text is out
    const s = await r.chat.steer({ threadId: ran.threadId, prompt: 'stop, do this', mode: 'interrupt' });
    expect(s).toMatchObject({ accepted: true, mode: 'interrupt' });
    await working;
    await r.drain();

    expect(r.prompts).toHaveLength(2);
    expect(lines(r.prompts[1]!)).toEqual(['user: go', 'user: stop, do this']);
    expect(r.rows(ran.threadId).map((m) => m.role)).toEqual(['user', 'user', 'assistant']);
    expect(JSON.stringify(r.rows(ran.threadId))).not.toContain('half an answ');
    // The cut goes on the run stream, after the text it cuts, so a client
    // drops all of that text. Not on the bus: there it could land first.
    const types = await r.streamTypes(ran.runId!, 1);
    const cut = types.indexOf('STEP_INTERRUPTED');
    expect(cut).toBeGreaterThan(types.indexOf('TEXT_MESSAGE_END'));
    expect(types.indexOf('TEXT_MESSAGE_END')).toBeGreaterThan(types.indexOf('TEXT_MESSAGE_CONTENT'));
    expect(types.lastIndexOf('TEXT_MESSAGE_CONTENT')).toBeGreaterThan(cut); // the new answer
    expect(r.notices(ran.threadId, 'STEP_INTERRUPTED')).toEqual([]);
    expect(await r.cuts(ran.runId!)).toBe(1);
    expect(await r.state(ran.threadId)).toBe('COMPLETED');
    expect(await r.admin.runs.listByThread(ran.threadId)).toHaveLength(1);
    expect(await r.kv.get(`agent:interrupt:${ran.threadId}`)).toBeNull();
  });

  it('while parked on an approval: the approval is closed and the run goes on', async () => {
    const r = await setup([
      { chunks: [call('a1', 'send'), finish('tool-calls')] },
      { chunks: [say('ok, the new thing'), finish('stop')] },
    ]);
    const ran = await r.chat.run({ prompt: 'go' });
    await r.next('dispatch');
    expect(await r.state(ran.threadId)).toBe('WAITING_FOR_INPUT');
    await r.chat.steer({ threadId: ran.threadId, prompt: 'forget it', mode: 'interrupt' });
    await r.drain();

    expect(await r.state(ran.threadId)).toBe('COMPLETED');
    expect(r.sent).toEqual([]);
    expect(await r.record(ran.threadId, 'INPUT_EXPIRED')).toEqual([{ toolCallId: 'a1', reason: 'steered' }]);
    expect(lines(r.prompts[1]!).slice(-2)).toEqual(['tool: a1', 'user: forget it']);
    const tool = r.rows(ran.threadId).find((m) => m.role === 'tool')!;
    expect((tool.content as any)[0].result).toEqual({ denied: true, reason: 'the user sent a new message' });
    expect(r.queue.items.some((j) => j.kind === 'expiry')).toBe(false); // withdrawn
    const late = await r.runtime.hitl.respond({ threadId: ran.threadId, toolCallId: 'a1', approved: true });
    expect(late).toEqual({ delivered: false, error: 'No matching pending input request' });
  });

  it('queue mode while parked on an approval: the run waits; the message comes after the answer', async () => {
    const r = await setup([
      { chunks: [call('a1', 'send'), finish('tool-calls')] },
      { chunks: [say('sent, and noted'), finish('stop')] },
    ]);
    const ran = await r.chat.run({ prompt: 'go' });
    await r.next('dispatch');
    await r.chat.steer({ threadId: ran.threadId, prompt: 'also cc me' });
    await r.drain();
    expect(await r.state(ran.threadId)).toBe('WAITING_FOR_INPUT');
    expect(r.prompts).toHaveLength(1);
    expect(await r.record(ran.threadId, 'PARK_DETACHED')).toHaveLength(0); // an approval never detaches

    const answer = await r.runtime.hitl.respond({ threadId: ran.threadId, toolCallId: 'a1', approved: true });
    expect(answer.delivered).toBe(true);
    await r.drain();
    expect(r.sent).toEqual(['sent']);
    expect(lines(r.prompts[1]!).slice(-2)).toEqual(['tool: a1', 'user: also cc me']);
    expect(await r.state(ran.threadId)).toBe('COMPLETED');
  });
});

describe('detached parks', () => {
  /** A run parked on three render jobs, then a queue-mode steer. */
  async function parkedOnThree(config: Partial<AgentConfig> = {}, steps: Step[] = []) {
    const r = await setup([
      { chunks: [call('j1', 'render', { jobId: '1' }), call('j2', 'render', { jobId: '2' }), call('j3', 'render', { jobId: '3' }), finish('tool-calls')] },
      ...(steps.length ? steps : [{ chunks: [say('while those render…'), finish('stop')] }]),
    ], config);
    const ran = await r.chat.run({ prompt: 'make three images' });
    await r.next('dispatch');
    expect(await r.state(ran.threadId)).toBe('WAITING_FOR_INPUT');
    return { r, ran };
  }

  it('three job parks and a steer: each is detached, the run goes on, results come back as notices', async () => {
    const g = gate();
    const { r, ran } = await parkedOnThree({}, [
      { gate: g.p, chunks: [say('while those render…'), finish('stop')] },
      { chunks: [say('image one is done'), finish('stop')] },
      { chunks: [say('all done'), finish('stop')] },
    ]);
    await r.chat.steer({ threadId: ran.threadId, prompt: 'meanwhile, a title?' });
    const working = r.next('wake');
    await r.untilCall(2);

    const detached = await r.record(ran.threadId, 'PARK_DETACHED');
    expect(detached.map((d) => d.toolCallId)).toEqual(['j1', 'j2', 'j3']);
    expect(detached[0].runId).toBe(ran.runId);
    expect(detached[0].expiresAt).toBeTruthy();
    expect(lines(r.prompts[1]!).slice(-4)).toEqual(['tool: j1', 'tool: j2', 'tool: j3', 'user: meanwhile, a title?']);
    const placeholders = r.rows(ran.threadId).filter((m) => m.role === 'tool').map((m) => (m.content as any)[0].result);
    expect(placeholders[0]).toEqual({
      status: 'running',
      note: 'This job is still running. Its result will arrive later as a message. Do not start it again.',
    });

    // The first job finishes while the run still works: taken at the step's
    // end, and the run goes on to tell the user.
    const answer = await r.runtime.hitl.respond({
      threadId: ran.threadId, toolCallId: 'j1', approved: true, payload: { url: 'https://img/1' },
    });
    expect(answer).toEqual({ delivered: true });
    const queued = await r.record(ran.threadId, 'PARK_RESULT_QUEUED');
    expect(queued).toEqual([{
      toolCallId: 'j1', toolName: 'render', runId: ran.runId, status: 'finished', approved: true,
      payload: { url: 'https://img/1' }, agent: 'chat',
    }]);
    g.open();
    await working;
    expect(r.prompts).toHaveLength(3);
    expect(lines(r.prompts[2]!).at(-1)).toBe('user: [Background job j1 (render) finished] {"url":"https://img/1"}');
    expect(r.resumed).toEqual([{ url: 'https://img/1' }]);
    const delivered = await r.record(ran.threadId, 'PARK_RESULT_DELIVERED');
    expect(delivered).toHaveLength(1);
    expect(delivered[0]).toMatchObject({ toolCallId: 'j1', toolName: 'render', runId: ran.runId, status: 'finished' });
    await r.drain();
    expect(await r.state(ran.threadId)).toBe('COMPLETED');

    // The other two come after the run ended: they wait for the next run.
    await r.runtime.hitl.respond({ threadId: ran.threadId, toolCallId: 'j2', approved: true, payload: { url: 'https://img/2' } });
    await r.runtime.hitl.respond({ threadId: ran.threadId, toolCallId: 'j3', approved: false });
    await r.drain();
    expect(await r.state(ran.threadId)).toBe('COMPLETED');
    expect(r.prompts).toHaveLength(3);

    await r.chat.run({ threadId: ran.threadId, prompt: 'thanks' });
    await r.drain();
    expect(lines(r.prompts[3]!).slice(-3)).toEqual([
      'user: thanks',
      'user: [Background job j2 (render) finished] {"url":"https://img/2"}',
      'user: [Background job j3 (render) was denied] {"denied":true}',
    ]);
    expect(await r.record(ran.threadId, 'PARK_RESULT_DELIVERED')).toHaveLength(3);
  });

  it('a detached park\'s deadline passes: a timed out notice, no resume', async () => {
    const r = await setup([
      { chunks: [call('j1', 'render', { jobId: '1', ttlMs: 300 }), finish('tool-calls')] },
      { chunks: [say('ok'), finish('stop')] },
    ]);
    const ran = await r.chat.run({ prompt: 'render' });
    await r.next('dispatch');
    await r.chat.steer({ threadId: ran.threadId, prompt: 'meanwhile' });
    await r.drain();
    expect(await r.state(ran.threadId)).toBe('COMPLETED');
    expect(await r.record(ran.threadId, 'PARK_DETACHED')).toHaveLength(1);

    await sleep(350);
    await r.next('expiry');
    const queued = await r.record(ran.threadId, 'PARK_RESULT_QUEUED');
    expect(queued).toMatchObject([{ toolCallId: 'j1', status: 'timed_out', approved: false, payload: null }]);
    const late = await r.runtime.hitl.respond({ threadId: ran.threadId, toolCallId: 'j1', approved: true });
    expect(late.delivered).toBe(false);

    await r.chat.run({ threadId: ran.threadId, prompt: 'next' });
    await r.drain();
    expect(lines(r.prompts.at(-1)!).at(-1)).toBe('user: [Background job j1 (render) timed out] {"timedOut":true}');
    expect(r.resumed).toEqual([]);
  });

  it('a result after the run ended waits for the next run, or with "wake" starts one', async () => {
    for (const mode of ['wait', 'wake'] as const) {
      const r = await setup([
        { chunks: [call('j1', 'render', { jobId: '1' }), finish('tool-calls')] },
        { chunks: [say('ok'), finish('stop')] },
      ], { detachedResults: mode });
      const ran = await r.chat.run({ prompt: 'render' });
      await r.next('dispatch');
      await r.chat.steer({ threadId: ran.threadId, prompt: 'meanwhile' });
      await r.drain();
      expect(await r.state(ran.threadId)).toBe('COMPLETED');
      const before = r.prompts.length;

      await r.runtime.hitl.respond({ threadId: ran.threadId, toolCallId: 'j1', approved: true, payload: 'done.png' });
      await r.drain();
      const runs = await r.admin.runs.listByThread(ran.threadId);
      if (mode === 'wait') {
        expect(r.prompts).toHaveLength(before);
        expect(runs).toHaveLength(1);
        await r.chat.run({ threadId: ran.threadId, prompt: 'and now?' });
        await r.drain();
        expect(lines(r.prompts.at(-1)!).slice(-2)).toEqual([
          'user: and now?', 'user: [Background job j1 (render) finished] done.png',
        ]);
      } else {
        expect(r.prompts).toHaveLength(before + 1);
        expect(runs).toHaveLength(2);
        expect(lines(r.prompts.at(-1)!).at(-1)).toBe('user: [Background job j1 (render) finished] done.png');
      }
      expect(await r.state(ran.threadId)).toBe('COMPLETED');
    }
  });

  it('a second answer for the same detached park is refused', async () => {
    const { r, ran } = await parkedOnThree();
    await r.chat.steer({ threadId: ran.threadId, prompt: 'meanwhile' });
    await r.drain();
    expect(await r.runtime.hitl.respond({ threadId: ran.threadId, toolCallId: 'j2', approved: true }))
      .toEqual({ delivered: true });
    // Its result is queued, so it is no longer waiting for an answer.
    expect(await r.runtime.hitl.respond({ threadId: ran.threadId, toolCallId: 'j2', approved: false }))
      .toEqual({ delivered: false, error: 'No matching pending input request' });
    // Two answers at once: the first to write the answer's key wins.
    await r.kv.set('agent:hitl-detached:j3', JSON.stringify({ approved: true }));
    expect(await r.runtime.hitl.respond({ threadId: ran.threadId, toolCallId: 'j3', approved: false }))
      .toEqual({ delivered: false, error: 'This request was already answered' });
    expect(await r.record(ran.threadId, 'PARK_RESULT_QUEUED')).toHaveLength(1);
  });
});

describe('the decision for a parked run', () => {
  const park = (id: string, over: Partial<PendingHitl> = {}): PendingHitl => ({
    toolCallId: id, toolName: 't', agentId: null, arguments: {}, frames: [], requestedAt: 0,
    reason: 'job', detachable: true, ...over,
  });
  const item = (kind: InboxItem['kind'], mode = 'queue'): InboxItem => ({
    kind, id: 'i', seq: 1, runId: 'r', mode, content: 'x', clientMessageId: '', toolCallId: '', toolName: '',
    status: '', approved: false, payload: null, agentName: '',
  });

  it('acts only for a message, detaches what can, skips the rest on interrupt', () => {
    expect(steerDecision([park('a')], ['open'], []).act).toBe(false);
    expect(steerDecision([park('a')], ['open'], [item('park-result')]).act).toBe(false);
    const d = steerDecision([park('a'), park('b', { reason: 'approval' })], ['open', 'open'], [item('message', 'interrupt')]);
    expect(d.act).toBe(true);
    expect(d.detach.map((p) => p.toolCallId)).toEqual(['a']);
    expect(d.skip.map((p) => p.toolCallId)).toEqual(['b']);
    // Queue mode waits for a park that cannot detach.
    expect(steerDecision([park('a'), park('b', { reason: 'approval' })], ['open', 'open'], [item('message')]).act).toBe(false);
    // A nested park never detaches; an answered park is not looked at.
    expect(steerDecision([park('a', { agentId: 'sub' })], ['open'], [item('message')]).act).toBe(false);
    expect(steerDecision([park('a', { reason: 'approval' })], ['answered'], [item('message')]).act).toBe(false);
  });
});

describe('park-result notices', () => {
  it('reads as one line of text, the same in both runtimes', () => {
    const part = (status: string, result: unknown) => ({ type: 'park-result', toolCallId: 'c1', toolName: 'generate_image', status, result });
    expect(parkResultText(part('finished', { url: 'https://x/1.png' })))
      .toBe('[Background job c1 (generate_image) finished] {"url":"https://x/1.png"}');
    expect(parkResultText(part('finished', 'a plain string'))).toBe('[Background job c1 (generate_image) finished] a plain string');
    expect(parkResultText(part('denied', { denied: true }))).toBe('[Background job c1 (generate_image) was denied] {"denied":true}');
    expect(parkResultText(part('timed_out', { timedOut: true })))
      .toBe('[Background job c1 (generate_image) timed out] {"timedOut":true}');
    // The model gets it as a text part.
    expect(toModelMessage({ role: 'user', content: [part('finished', 'ok')] }).content)
      .toEqual([{ type: 'text', text: '[Background job c1 (generate_image) finished] ok' }]);
  });

  // The cases the Go runtime reads too (packages/parity).
  const fixture = join(import.meta.dir, '../../parity/park-result-notices.json');
  it.skipIf(!existsSync(fixture))('matches the shared parity cases', () => {
    const cases = JSON.parse(readFileSync(fixture, 'utf8')) as Array<{ part: Record<string, unknown>; text: string }>;
    expect(cases.length).toBeGreaterThan(0);
    for (const c of cases) {
      expect(parkResultText(c.part)).toBe(c.text);
      expect(toModelMessage({ role: 'user', content: [c.part] }).content).toEqual([{ type: 'text', text: c.text }]);
    }
  });
});

describe('parity fixes', () => {
  /** Make the next record write of `type` fail once. */

  it('a lost lock stops every take: at the top of a step and after a cut', async () => {
    const r = await setup([{ hang: '' }]);
    const deps = {
      storage: r.storage, admin: r.admin, bus: r.bus, queue: r.queue, kv: r.kv,
      resolveModel: () => ({ instance: () => r.model, contextWindow: 128_000 }),
      config: resolveConfig({}),
    } as any;
    const agent = { name: 'chat', kind: 'stream-text' as const, spec: {}, args: {} };
    let took = 0;
    const base = {
      agentId: null, kind: 'stream-text' as const, model: r.model as any,
      messages: [{ role: 'user', content: 'go' }], tools: {}, maxSteps: 5,
      takeInbox: async () => { took++; return []; },
    };

    // An interrupt between calls: the take at the top of the step.
    const between = new Steering();
    between.interrupt('n1');
    await expect(runLoop(deps, agent, 't1', {
      ...base, abortSignal: new AbortController().signal, fenced: () => true, steering: between,
    }, new RunLedger())).rejects.toBeInstanceOf(RunLockLostError);
    expect(r.prompts).toHaveLength(0);

    // An interrupt that cuts the call: the take after the cut.
    const cut = new Steering();
    let lost = false;
    const running = runLoop(deps, agent, 't1', {
      ...base, abortSignal: new AbortController().signal, fenced: () => lost, steering: cut,
    }, new RunLedger());
    await r.untilCall(1);
    lost = true;
    cut.interrupt('n2');
    await expect(running).rejects.toBeInstanceOf(RunLockLostError);
    expect(took).toBe(0);
  });

  it('a parked thread with no open park goes on when a steer message waits', async () => {
    const r = await setup([
      { chunks: [call('a1', 'send'), finish('tool-calls')] },
      { chunks: [say('on it'), finish('stop')] },
    ]);
    const ran = await r.chat.run({ prompt: 'go' });
    await r.next('dispatch');
    await r.chat.steer({ threadId: ran.threadId, prompt: 'forget it', mode: 'interrupt' });
    // A steer let go of the park and the worker died before the resume.
    await r.storage.messages.append(ran.threadId, {
      role: 'tool', agentId: null,
      content: [{ type: 'tool-result', toolCallId: 'a1', toolName: 'send', result: { denied: true } }],
    });
    await r.drain();
    expect(await r.state(ran.threadId)).toBe('COMPLETED');
    expect(lines(r.prompts[1]!).slice(-2)).toEqual(['tool: a1', 'user: forget it']);
  });

  it('a run with no run id does not steer', async () => {
    const r = await setup([{ chunks: [call('a1', 'send'), finish('tool-calls')] }]);
    const ran = await r.chat.run({ prompt: 'go' });
    await r.next('dispatch');
    await r.chat.steer({ threadId: ran.threadId, prompt: 'forget it', mode: 'interrupt' });
    r.queue.items.length = 0;
    r.queue.delays.length = 0;
    await r.runtime.worker.handleJob({ threadId: ran.threadId, model: 'gpt-4o', agent: 'chat' });
    expect(await r.state(ran.threadId)).toBe('WAITING_FOR_INPUT');
    expect(await r.record(ran.threadId, 'INPUT_EXPIRED')).toHaveLength(0);
    expect(await r.record(ran.threadId, 'MESSAGE_STEERED')).toHaveLength(0);
    expect(r.queue.items.filter((j) => j.kind === 'wake')).toHaveLength(0); // no endless poke
  });

  it('a detached result whose save fails can still land later', async () => {
    const { r, ran } = await (async () => {
      const r = await setup([
        { chunks: [call('j1', 'render', { jobId: '1', ttlMs: 300 }), finish('tool-calls')] },
        { chunks: [say('ok'), finish('stop')] },
      ]);
      const ran = await r.chat.run({ prompt: 'render' });
      await r.next('dispatch');
      await r.chat.steer({ threadId: ran.threadId, prompt: 'meanwhile' });
      await r.drain();
      return { r, ran };
    })();
    // The answer: its key is given back and the error comes out.
    failOnce(r, 'PARK_RESULT_QUEUED');
    await expect(r.runtime.hitl.respond({ threadId: ran.threadId, toolCallId: 'j1', approved: true }))
      .rejects.toThrow('store down');
    expect(await r.kv.get('agent:hitl-detached:j1')).toBeNull();
    // The expiry: logged, and its key given back too.
    await sleep(350);
    failOnce(r, 'PARK_RESULT_QUEUED');
    await r.next('expiry');
    expect(await r.kv.get('agent:hitl-detached:j1')).toBeNull();
    expect(await r.record(ran.threadId, 'PARK_RESULT_QUEUED')).toHaveLength(0);
    // The expiry is queued again, a minute out, and that one lands it.
    const again = r.queue.items.findIndex((j) => j.kind === 'expiry');
    expect(again).toBeGreaterThanOrEqual(0);
    expect(r.queue.delays[again]).toBe(60);
    expect(r.queue.keyOf(r.queue.items[again]!)).toBe('hitl-expiry:j1');
    await r.next('expiry');
    expect(await r.record(ran.threadId, 'PARK_RESULT_QUEUED')).toMatchObject([{ toolCallId: 'j1', status: 'timed_out' }]);
  });

  it('a cancel whose save fails gives its claim back, so a retry works', async () => {
    const r = await setup([{}]);
    const ran = await r.chat.run({ prompt: 'go' });
    const s = await r.chat.steer({ threadId: ran.threadId, prompt: 'x' });
    failOnce(r, 'MESSAGE_UNQUEUED');
    await expect(r.chat.cancelSteer({ threadId: ran.threadId, messageId: s.messageId! })).rejects.toThrow('store down');
    expect(await r.kv.get(inboxClaimKey(s.messageId!))).toBeNull();
    expect(await r.chat.cancelSteer({ threadId: ran.threadId, messageId: s.messageId! })).toEqual({ accepted: true });
  });

  it('a claim left by a run that died for good does not hold the message', async () => {
    const r = await setup([{ chunks: [say('ok'), finish('stop')] }]);
    const ran = await r.chat.run({ prompt: 'go' });
    const taken = await r.chat.steer({ threadId: ran.threadId, prompt: 'take me' });
    const cancelled = await r.chat.steer({ threadId: ran.threadId, prompt: 'cancel me' });
    await r.kv.set(inboxClaimKey(taken.messageId!), 'taken:dead-run');
    await r.kv.set(inboxClaimKey(cancelled.messageId!), 'taken:dead-run');
    expect(await r.chat.cancelSteer({ threadId: ran.threadId, messageId: cancelled.messageId! })).toEqual({ accepted: true });
    await r.next('dispatch');
    await r.drain();
    expect(lines(r.prompts[0]!)).toEqual(['user: go', 'user: take me']);
    // A claim held by the current run is still that run's.
    const r2 = await setup([{}]);
    const ran2 = await r2.chat.run({ prompt: 'go' });
    const held = await r2.chat.steer({ threadId: ran2.threadId, prompt: 'mine' });
    await r2.kv.set(inboxClaimKey(held.messageId!), `taken:${ran2.runId}`);
    expect(await r2.chat.cancelSteer({ threadId: ran2.threadId, messageId: held.messageId! }))
      .toEqual({ accepted: false, error: 'The run has already taken this message' });
  });

  it('cancelling the last interrupt message clears the interrupt', async () => {
    const r = await setup([{}]);
    const ran = await r.chat.run({ prompt: 'go' });
    const key = `agent:interrupt:${ran.threadId}`;
    const a = await r.chat.steer({ threadId: ran.threadId, prompt: 'a', mode: 'interrupt' });
    const b = await r.chat.steer({ threadId: ran.threadId, prompt: 'b', mode: 'interrupt' });
    expect(await r.chat.cancelSteer({ threadId: ran.threadId, messageId: a.messageId! })).toEqual({ accepted: true });
    expect(await r.kv.get(key)).not.toBeNull(); // b still wants it
    expect(await r.chat.cancelSteer({ threadId: ran.threadId, messageId: b.messageId! })).toEqual({ accepted: true });
    expect(await r.kv.get(key)).toBeNull();
  });

  it('an unknown park status reads as timed out; an unset mode as queue', () => {
    expect(parkResultText({ toolCallId: 'c1', toolName: 't', status: 'odd', result: { timedOut: true } }))
      .toBe('[Background job c1 (t) timed out] {"timedOut":true}');
    expect(parkResultText({ toolCallId: 'c1', toolName: 't', result: { timedOut: true } }))
      .toBe('[Background job c1 (t) timed out] {"timedOut":true}');
  });
});

describe('review fixes, round 2', () => {
  /** A run parked on one render job. */

  it('an answer that lands just before the detach is settled the usual way', async () => {
    const { r, ran } = await parkedOnOne();
    await r.chat.steer({ threadId: ran.threadId, prompt: 'meanwhile' });
    // The answer lands after the segment found the park open, before its claim.
    const set = r.kv.set.bind(r.kv);
    r.kv.set = (async (key: string, value: string, opts?: any) => {
      if (key === 'agent:hitl:j1' && value === STEER_DETACH_MARKER) {
        await set(key, JSON.stringify({ approved: true, payload: 'img.png' }));
      }
      return set(key, value, opts);
    }) as typeof r.kv.set;
    await r.drain();
    expect(await r.record(ran.threadId, 'PARK_DETACHED')).toHaveLength(0);
    expect(r.resumed).toEqual(['img.png']);
    const tool = r.rows(ran.threadId).find((m) => m.role === 'tool')!;
    expect((tool.content as any)[0].result).toBe('img.png');
    expect(lines(r.prompts[1]!).slice(-2)).toEqual(['tool: j1', 'user: meanwhile']);
    expect(await r.state(ran.threadId)).toBe('COMPLETED');
  });

  it('an answer that meets the detach marker is queued as a detached result', async () => {
    const { r, ran } = await parkedOnOne();
    await r.kv.set('agent:hitl:j1', STEER_DETACH_MARKER);
    expect(await r.runtime.hitl.respond({ threadId: ran.threadId, toolCallId: 'j1', approved: true, payload: 'a.png' }))
      .toEqual({ delivered: true });
    expect(await r.record(ran.threadId, 'PARK_RESULT_QUEUED'))
      .toMatchObject([{ toolCallId: 'j1', status: 'finished', payload: 'a.png' }]);
  });

  it('an answer that meets the skip marker is refused', async () => {
    const { r, ran } = await parkedOnOne();
    await r.kv.set('agent:hitl:j1', STEER_SKIP_MARKER);
    expect(await r.runtime.hitl.respond({ threadId: ran.threadId, toolCallId: 'j1', approved: true }))
      .toEqual({ delivered: false, error: 'No matching pending input request' });
    expect(await r.record(ran.threadId, 'PARK_RESULT_QUEUED')).toHaveLength(0);
  });

  it('a marker left on a park still open is acted on again by the retry', async () => {
    const { r, ran } = await parkedOnOne();
    await r.chat.steer({ threadId: ran.threadId, prompt: 'meanwhile' });
    // A segment wrote its claim and died before the placeholder.
    await r.kv.set('agent:hitl:j1', STEER_DETACH_MARKER);
    await r.drain();
    expect(await r.record(ran.threadId, 'PARK_DETACHED')).toHaveLength(1);
    expect(r.resumed).toEqual([]);
    expect(await r.state(ran.threadId)).toBe('COMPLETED');
  });

  it('a queue mode steer to a run parked on an approval opens no segment and checks no billing', async () => {
    const stages: string[] = [];
    const r = await setup([{ chunks: [call('a1', 'send'), finish('tool-calls')] }], {
      billingPreCheck: async (c) => {
        stages.push(c.stage);
        return { ok: true };
      },
    });
    const ran = await r.chat.run({ prompt: 'go' });
    await r.next('dispatch');
    const started = (await r.record(ran.threadId, 'RUN_STARTED')).length;
    await r.chat.steer({ threadId: ran.threadId, prompt: 'also cc me' });
    const checks = stages.length;
    await r.next('wake');
    expect(stages).toHaveLength(checks); // no pickup check for the wake
    expect(await r.record(ran.threadId, 'RUN_STARTED')).toHaveLength(started);
    expect(await r.state(ran.threadId)).toBe('WAITING_FOR_INPUT');
  });

  it('a claim left by a dead run does not stop the look from starting a run', async () => {
    const r = await setup([
      { chunks: [say('first'), finish('stop')] },
      { chunks: [say('second'), finish('stop')] },
    ]);
    const ran = await r.chat.run({ prompt: 'go' });
    let steered = false;
    r.hooks.onSettle = async () => {
      if (steered) return;
      steered = true;
      const s = await r.chat.steer({ threadId: ran.threadId, prompt: 'just in time' });
      await r.kv.set(inboxClaimKey(s.messageId!), 'taken:dead-run');
    };
    await r.next('dispatch');
    await r.drain();
    expect(await r.admin.runs.listByThread(ran.threadId)).toHaveLength(2);
    expect(lines(r.prompts[1]!).at(-1)).toBe('user: just in time');
  });

  it('a segment with no run id never reads the interrupt', async () => {
    const g = gate();
    const r = await setup([{ gate: g.p, chunks: [say('ok'), finish('stop')] }]);
    const ran = await r.chat.run({ prompt: 'go' });
    const [job] = r.queue.items.splice(0, 1);
    r.queue.delays.splice(0, 1);
    await r.kv.set(`agent:interrupt:${ran.threadId}`, 'n1');
    const read: string[] = [];
    const get = r.kv.get.bind(r.kv);
    r.kv.get = (async (key: string) => {
      read.push(key);
      return get(key);
    }) as typeof r.kv.get;
    const { runId: _drop, ...legacy } = job!;
    const working = r.runtime.worker.handleJob(legacy as RunJob);
    await r.untilCall(1);
    await sleep(50); // several control polls
    g.open();
    await working;
    expect(read.filter((k) => k.startsWith('agent:interrupt:'))).toEqual([]);
    expect(await r.cuts(ran.runId!)).toBe(0);
  });
});

describe('review fixes, round 3', () => {
  it('a wake keeps the retry budget of a run waiting out a retry', async () => {
    const r = await setup([{}]);
    const ran = await r.chat.run({ prompt: 'go' });
    const key = attemptsKey(counterScope(ran.threadId, ran.runId));
    await r.kv.set(key, '1');
    await r.chat.steer({ threadId: ran.threadId, prompt: 'x' });
    await r.next('wake');
    expect(await r.kv.get(key)).toBe('1');
  });

  it('an interrupt that comes while a tool runs lets it finish; the message is taken after', async () => {
    const toolGate = gate();
    let started!: () => void;
    const toolStarted = new Promise<void>((res) => (started = res));
    let runs = 0;
    const slow = tool({
      inputSchema: z.object({}),
      execute: async () => {
        runs++;
        started();
        await toolGate.p;
        return { done: true };
      },
    });
    const r = await setup([
      { chunks: [call('c1', 'slow'), finish('tool-calls')] },
      { chunks: [say('ok'), finish('stop')] },
    ], {}, { slow });
    const ran = await r.chat.run({ prompt: 'go' });
    const working = r.next('dispatch');
    await toolStarted;
    await r.chat.steer({ threadId: ran.threadId, prompt: 'stop, do this', mode: 'interrupt' });
    await sleep(50); // several control polls
    toolGate.open();
    await working;
    await r.drain();

    expect(runs).toBe(1);
    expect(await r.cuts(ran.runId!)).toBe(0);
    expect(lines(r.prompts[1]!)).toEqual(['user: go', 'call: c1', 'tool: c1', 'user: stop, do this']);
    expect(await r.state(ran.threadId)).toBe('COMPLETED');
    expect(await r.kv.get(`agent:interrupt:${ran.threadId}`)).toBeNull();
  });

  it('a marker on an expired park is not acted on: the park times out', async () => {
    const r = await setup([
      { chunks: [call('j1', 'render', { jobId: '1', ttlMs: 300 }), finish('tool-calls')] },
      { chunks: [say('ok'), finish('stop')] },
    ]);
    const ran = await r.chat.run({ prompt: 'render' });
    await r.next('dispatch');
    await r.kv.set('agent:hitl:j1', STEER_DETACH_MARKER);
    await sleep(350);
    await r.chat.steer({ threadId: ran.threadId, prompt: 'meanwhile' });
    await r.drain();
    expect(await r.record(ran.threadId, 'PARK_DETACHED')).toHaveLength(0);
    const tool = r.rows(ran.threadId).find((m) => m.role === 'tool')!;
    expect((tool.content as any)[0].result).toEqual({ responded: false, cancelled: true, reason: 'timeout' });
    expect(await r.state(ran.threadId)).toBe('COMPLETED');
  });

  it('a resend of a message that was unqueued is a new message', async () => {
    const r = await setup([{}]);
    const ran = await r.chat.run({ prompt: 'go' });
    const first = await r.chat.steer({ threadId: ran.threadId, prompt: 'x', clientMessageId: 'c-1' });
    await r.chat.cancelSteer({ threadId: ran.threadId, messageId: first.messageId! });
    const again = await r.chat.steer({ threadId: ran.threadId, prompt: 'x', clientMessageId: 'c-1' });
    expect(again.accepted).toBe(true);
    expect(again.messageId).not.toBe(first.messageId);
    expect(await r.record(ran.threadId, 'MESSAGE_QUEUED')).toHaveLength(2);
    // Its own resend is still a no-op.
    const third = await r.chat.steer({ threadId: ran.threadId, prompt: 'x', clientMessageId: 'c-1' });
    expect(third.messageId).toBe(again.messageId);
  });

  it('an interrupt never skips a park that is not the main agent\'s own', () => {
    const park = (over: Partial<PendingHitl>): PendingHitl => ({
      toolCallId: 'p', toolName: 't', agentId: null, arguments: {}, frames: [], requestedAt: 0,
      reason: 'approval', ...over,
    });
    const msg = {
      kind: 'message', id: 'i', seq: 1, runId: 'r', mode: 'interrupt', content: 'x', clientMessageId: '', toolCallId: '',
      toolName: '', status: '', approved: false, payload: null, agentName: '',
    } as InboxItem;
    expect(steerDecision([park({})], ['open'], [msg]).act).toBe(true);
    expect(steerDecision([park({ agentId: 'sub' })], ['open'], [msg]).act).toBe(false);
    expect(steerDecision([park({ frames: [{ toolCallId: 'f', agentId: null } as any] })], ['open'], [msg]).act).toBe(false);
  });
});

describe('review fixes, round 4', () => {
  it('a message an older run took cannot be cancelled once a newer run is current', async () => {
    const r = await setup([
      { chunks: [say('one'), finish('stop')] },
      { chunks: [say('two'), finish('stop')] },
    ]);
    const ran = await r.chat.run({ prompt: 'go' });
    const kept = await r.chat.steer({ threadId: ran.threadId, prompt: 'keep me' });
    await r.next('dispatch');
    await r.drain();
    expect(lines(r.prompts[0]!)).toEqual(['user: go', 'user: keep me']);
    // A newer run is the current one, so the old run's claim looks stale.
    const again = await r.chat.run({ threadId: ran.threadId, prompt: 'again' });
    expect(again.runId).not.toBe(ran.runId);
    expect(await r.chat.cancelSteer({ threadId: ran.threadId, messageId: kept.messageId! }))
      .toEqual({ accepted: false, error: 'The run has already taken this message' });
    expect(await r.record(ran.threadId, 'MESSAGE_UNQUEUED')).toEqual([]);
  });

  it('a key a steer sets just after the take read it does not cut the next call', async () => {
    const g = gate();
    const r = await setup([
      { gate: g.p, chunks: [say('ok'), finish('stop')] },
      { chunks: [say('cut for nothing, then again'), finish('stop')] },
    ]);
    const ran = await r.chat.run({ prompt: 'go' });
    await r.chat.steer({ threadId: ran.threadId, prompt: 'b', mode: 'interrupt' });
    const key = `agent:interrupt:${ran.threadId}`;
    // The steer's key lands after the take read the key, as the take claims
    // the message: its message is saved already, so this take gets it.
    const set = r.kv.set.bind(r.kv);
    let late = false;
    r.kv.set = (async (k: string, v: string, o?: any) => {
      const done = await set(k, v, o);
      if (k.startsWith('agent:inbox-claim:') && v.startsWith('taken:') && !late) {
        late = true;
        await set(key, 'late');
      }
      return done;
    }) as typeof r.kv.set;
    const working = r.next('dispatch');
    await r.untilCall(1);
    await sleep(50); // several polls of the key
    expect(await r.kv.get(key)).toBeNull();
    g.open();
    await working;
    await r.drain();
    expect(late).toBe(true);
    expect(r.prompts).toHaveLength(1);
    expect(lines(r.prompts[0]!)).toEqual(['user: go', 'user: b']);
  });

  it('a marker on an expired park whose answer is queued finishes the detach, not a timeout', async () => {
    const r = await setup([
      { chunks: [call('j1', 'render', { jobId: '1', ttlMs: 300 }), finish('tool-calls')] },
      { chunks: [say('ok'), finish('stop')] },
    ]);
    const ran = await r.chat.run({ prompt: 'render' });
    await r.next('dispatch');
    // A segment claimed the park to detach it and died; the job's answer
    // then met the marker and was queued as its result.
    await r.kv.set('agent:hitl:j1', STEER_DETACH_MARKER);
    expect(await r.runtime.hitl.respond({ threadId: ran.threadId, toolCallId: 'j1', approved: true, payload: 'a.png' }))
      .toEqual({ delivered: true });
    await sleep(350); // past the deadline before any segment ran
    await r.drain();
    expect(await r.record(ran.threadId, 'PARK_DETACHED')).toHaveLength(1);
    const results = r.rows(ran.threadId).filter((m) => m.role === 'tool').map((m) => (m.content as any)[0].result);
    expect(results).toHaveLength(1);
    expect(results[0]).not.toMatchObject({ reason: 'timeout' });
    expect(await r.record(ran.threadId, 'PARK_RESULT_DELIVERED')).toMatchObject([{ toolCallId: 'j1', status: 'finished' }]);
    expect(await r.state(ran.threadId)).toBe('COMPLETED');
  });

  it('a job result read by a run without that tool goes in as the job answered it', async () => {
    const r = await setup([
      { chunks: [call('j1', 'render', { jobId: '1' }), finish('tool-calls')] },
      { chunks: [say('running'), finish('stop')] },
      { chunks: [say('here it is'), finish('stop')] },
    ]);
    const other = r.runtime.createStreamTextAgent({ name: 'other', model: 'gpt-4o', tools: {} });
    const ran = await r.chat.run({ prompt: 'render' });
    await r.next('dispatch');
    await r.chat.steer({ threadId: ran.threadId, prompt: 'meanwhile' });
    await r.drain();
    expect(await r.state(ran.threadId)).toBe('COMPLETED');
    expect(await r.runtime.hitl.respond({ threadId: ran.threadId, toolCallId: 'j1', approved: true, payload: 'a.png' }))
      .toEqual({ delivered: true });
    await r.drain();
    expect((await other.run({ threadId: ran.threadId, prompt: 'is it done?' })).accepted).toBe(true);
    await r.drain();
    const notice = r.rows(ran.threadId).flatMap((m) => (Array.isArray(m.content) ? m.content : []))
      .find((part: any) => part.type === 'park-result') as any;
    expect(notice).toMatchObject({ toolCallId: 'j1', status: 'finished', result: 'a.png' });
  });

  it('the snapshot carries a job a past run let go of, until a run takes its result', async () => {
    const r = await setup([
      { chunks: [call('j1', 'render', { jobId: '1' }), finish('tool-calls')] },
      { chunks: [say('running'), finish('stop')] },
      { chunks: [say('here it is'), finish('stop')] },
    ]);
    const ran = await r.chat.run({ prompt: 'render' });
    await r.next('dispatch');
    await r.chat.steer({ threadId: ran.threadId, prompt: 'meanwhile' });
    await r.drain();
    expect(await r.state(ran.threadId)).toBe('COMPLETED');
    const types = async () => (await r.runtime.getThreadSnapshot(ran.threadId))!.activeEvents.map((e) => e.type);
    expect(await types()).toEqual(['PARK_DETACHED']);

    expect((await r.runtime.hitl.respond({ threadId: ran.threadId, toolCallId: 'j1', approved: true, payload: 'a.png' })).delivered)
      .toBe(true);
    await r.drain();
    expect(await types()).toEqual(['PARK_DETACHED', 'PARK_RESULT_QUEUED']);

    await r.chat.run({ threadId: ran.threadId, prompt: 'is it done?' });
    await r.drain();
    expect(await r.record(ran.threadId, 'PARK_RESULT_DELIVERED')).toHaveLength(1);
    expect(await types()).toEqual([]);
  });

  it('a detach whose record fails is done again, and the job result still lands', async () => {
    const { r, ran } = await parkedOnOne();
    await r.chat.steer({ threadId: ran.threadId, prompt: 'meanwhile' });
    failOnce(r, 'PARK_DETACHED');
    await r.drain();
    expect(await r.record(ran.threadId, 'PARK_DETACHED')).toHaveLength(1);
    expect(r.rows(ran.threadId).filter((m) => m.role === 'tool')).toHaveLength(1);
    expect(await r.runtime.hitl.respond({ threadId: ran.threadId, toolCallId: 'j1', approved: true, payload: 'a.png' }))
      .toEqual({ delivered: true });
    expect(await r.record(ran.threadId, 'PARK_RESULT_QUEUED'))
      .toMatchObject([{ toolCallId: 'j1', status: 'finished', payload: 'a.png' }]);
  });

  it('a detach whose placeholder fails is done again: the park was still open', async () => {
    const { r, ran } = await parkedOnOne();
    await r.chat.steer({ threadId: ran.threadId, prompt: 'meanwhile' });
    const append = r.storage.messages.append.bind(r.storage.messages);
    let failed = false;
    r.storage.messages.append = (async (threadId: string, m: any) => {
      if (!failed && m.role === 'tool') {
        failed = true;
        throw new Error('store down');
      }
      return append(threadId, m);
    }) as typeof r.storage.messages.append;
    await r.drain();
    expect(failed).toBe(true);
    expect(r.rows(ran.threadId).filter((m) => m.role === 'tool')).toHaveLength(1);
    expect(await r.runtime.hitl.respond({ threadId: ran.threadId, toolCallId: 'j1', approved: true, payload: 'a.png' }))
      .toEqual({ delivered: true });
    expect(await r.record(ran.threadId, 'PARK_RESULT_QUEUED'))
      .toMatchObject([{ toolCallId: 'j1', status: 'finished', payload: 'a.png' }]);
  });
});

describe('config', () => {
  it('defaults and checks steerInboxMax and detachedResults', () => {
    const c = resolveConfig();
    expect(c.steerInboxMax).toBe(20);
    expect(c.detachedResults).toBe('wait');
    expect(() => resolveConfig({ steerInboxMax: 0 })).toThrow();
    expect(() => resolveConfig({ detachedResults: 'later' as any })).toThrow();
  });
});
