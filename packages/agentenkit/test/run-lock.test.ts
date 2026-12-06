import { describe, expect, it } from 'bun:test';
import { simulateReadableStream, tool } from 'ai';
import { z } from 'zod';
import type { LanguageModelV1StreamPart } from './v1-mock.js';
import { MockLanguageModelV1 } from './v1-mock.js';
import { setupAgentCore } from '../src/runtime.js';
import { MemoryAdminStore } from '../src/admin/memory.js';
import { MemoryBus, MemoryKv, MemoryQueue, MemoryStorage } from '../src/adapters/memory.js';
import { parkForInput } from '../src/core/hitl.js';
import { Lease, parseLockValue, runLockKey } from '../src/core/lease.js';
import { resolveConfig, type AgentConfig } from '../src/core/types.js';
import type { RuntimePorts } from '../src/ports/runtime.js';

// Workstream B: the run lock names its holder's run, delivery and grip, is
// renewed while held, and is only ever freed by the holder that took it.

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

/** A model whose call takes `latencyMs`, and fails when the run aborts. */
function slowModel(latencyMs = 50) {
  return new MockLanguageModelV1({
    provider: 'mock',
    modelId: 'mock-slow',
    doStream: async ({ abortSignal }: any) => {
      await new Promise<void>((resolve, reject) => {
        const timer = setTimeout(resolve, latencyMs);
        abortSignal?.addEventListener('abort', () => {
          clearTimeout(timer);
          reject(Object.assign(new Error('aborted'), { name: 'AbortError' }));
        });
      });
      const chunks: LanguageModelV1StreamPart[] = [
        { type: 'text-delta', textDelta: 'reply' },
        { type: 'finish', finishReason: 'stop', usage: { promptTokens: 10, completionTokens: 5 } },
      ];
      return { stream: simulateReadableStream({ chunks }), rawCall: { rawPrompt: null, rawSettings: {} } };
    },
  });
}

async function makeRuntime(model: any, config: Partial<AgentConfig> = {}) {
  const storage = new MemoryStorage();
  const queue = new MemoryQueue();
  const kv = new MemoryKv();
  const runtime = await setupAgentCore({
    storage, bus: new MemoryBus(), queue, kv,
    admin: new MemoryAdminStore(),
    resolveModel: () => ({ instance: () => model, contextWindow: 128_000 }),
    config: resolveConfig({ stopPollMs: 20, ...config }),
  });
  const chat = runtime.createStreamTextAgent({ name: 'chat', model: 'gpt-4o' });
  return { runtime, chat, storage, queue, kv };
}

const leaseDeps = (runLockLeaseSeconds: number) =>
  ({
    kv: new MemoryKv(),
    config: resolveConfig({ runLockLeaseSeconds }),
    log: { error: () => undefined },
  }) as unknown as RuntimePorts;

describe('Lease', () => {
  it('parses a lock value, and a bare run id from before dispatch ids', () => {
    expect(parseLockValue('r1/d1/n1')).toEqual({ runId: 'r1', dispatchId: 'd1' });
    expect(parseLockValue('r1')).toEqual({ runId: 'r1', dispatchId: null });
    expect(parseLockValue(null)).toEqual({ runId: null, dispatchId: null });
  });

  it('one holder at a time, even for the same job', async () => {
    const deps = leaseDeps(60);
    const a = await Lease.acquire(deps, 't1', 'r1', 'd1');
    expect(a).not.toBeNull();
    expect(await Lease.acquire(deps, 't1', 'r1', 'd1')).toBeNull();
    await a!.release();
    const c = await Lease.acquire(deps, 't1', 'r1', 'd1');
    expect(c).not.toBeNull();
    await c!.release();
  });

  // The case the nonce exists for: a stalled worker's lease lapses and the
  // queue's redelivery of the SAME job takes the lock.
  it('a stalled holder learns it lost the lock, and cannot free the new holder\'s', async () => {
    const deps = leaseDeps(1);
    const stalled = (await Lease.acquire(deps, 't1', 'r1', 'd1'))!;
    await deps.kv.del(runLockKey('t1')); // its lease lapsed while it stalled
    const fresh = (await Lease.acquire(deps, 't1', 'r1', 'd1'))!;
    expect(fresh).not.toBeNull();

    let lost = false;
    stalled.keep(() => (lost = true));
    for (let i = 0; i < 40 && !lost; i++) await sleep(25);
    expect(lost).toBe(true);
    expect(stalled.lost).toBe(true);

    await stalled.release();
    expect(parseLockValue(await deps.kv.get(runLockKey('t1'))).runId).toBe('r1'); // still the new holder's
    await fresh.release();
    expect(await deps.kv.get(runLockKey('t1'))).toBeNull();
  });

  it('a kept lease outlives its own length', async () => {
    const deps = leaseDeps(1);
    const lease = (await Lease.acquire(deps, 't1', 'r1', undefined))!;
    lease.keep();
    await sleep(1_400);
    expect(await deps.kv.get(runLockKey('t1'))).not.toBeNull();
    expect(lease.lost).toBe(false);
    await lease.release();
  });
});

describe('execute and the run lock', () => {
  it('keeps the lock through a step longer than the lease, then frees it', async () => {
    const { chat, queue, kv } = await makeRuntime(slowModel(1_400), { runLockLeaseSeconds: 1 });
    const ran = await chat.run({ prompt: 'a' });
    const job = queue.items[0]!;
    const running = chat.executeWithPolicy({ ...job, model: 'gpt-4o' });
    await sleep(1_200); // past the lease: only a renewal keeps it
    expect(parseLockValue(await kv.get(runLockKey(ran.threadId))).runId).toBe(ran.runId!);
    await running;
    expect(await kv.get(runLockKey(ran.threadId))).toBeNull();
    expect(await kv.get(`agent:state:${ran.threadId}`)).toBe('COMPLETED');
  }, 10_000);

  it('a lost lock ends the segment without finalizing it as a stop, and the job comes back', async () => {
    const { chat, queue, kv, storage } = await makeRuntime(slowModel(1_500), { runLockLeaseSeconds: 1 });
    const ran = await chat.run({ prompt: 'a' });
    const job = queue.items[0]!;
    const running = chat.executeWithPolicy({ ...job, model: 'gpt-4o' });
    await sleep(50);
    // Another holder takes over (a lapsed lease the queue redelivered).
    await kv.set(runLockKey(ran.threadId), `${ran.runId}/another-delivery/w2`);
    await running;
    expect(await kv.get(`agent:state:${ran.threadId}`)).toBe('RUNNING'); // not CANCELLED
    expect((await storage.threads.get(ran.threadId))!.state).toBe('RUNNING');
    expect(await kv.get(runLockKey(ran.threadId))).toBe(`${ran.runId}/another-delivery/w2`); // left alone
    expect(queue.items).toHaveLength(2); // it comes back once the lock is free
    expect(queue.items[1]!.runId).toBe(ran.runId);
  }, 10_000);
});

describe('lock conflicts', () => {
  it('drops the queue\'s duplicate of the job that holds the lock', async () => {
    const { chat, queue, kv } = await makeRuntime(slowModel());
    const ran = await chat.run({ prompt: 'a' });
    const job = queue.items[0]!;
    expect(job.dispatchId).toBeTruthy(); // every enqueue is stamped
    await kv.set(runLockKey(ran.threadId), `${ran.runId}/${job.dispatchId}/other-worker`);
    await chat.executeWithPolicy({ ...job, model: 'gpt-4o' });
    expect(queue.items).toHaveLength(1);
  });

  it('redrives another delivery of the running run instead of dropping it', async () => {
    const { chat, queue, kv } = await makeRuntime(slowModel());
    const ran = await chat.run({ prompt: 'a' });
    const job = queue.items[0]!;
    // Say the failed segment that queued this retry has not let go yet.
    // Dropping the retry would leave the thread RUNNING with nobody on it.
    await kv.set(runLockKey(ran.threadId), `${ran.runId}/earlier-delivery/w1`);
    await chat.executeWithPolicy({ ...job, model: 'gpt-4o' });
    expect(queue.items).toHaveLength(2);
    expect(queue.items[1]!.dispatchId).not.toBe(job.dispatchId); // a delivery of its own
  });

  // The fast-answer case: an approval answered while the parking segment
  // still holds the lock used to be dropped as a duplicate, and then expired.
  it('redrives a resume that arrives while the parking segment still holds the lock', async () => {
    const { chat, queue, kv, storage } = await makeRuntime(slowModel());
    const ran = await chat.run({ prompt: 'a' });
    const job = queue.items[0]!;
    const current = (await storage.threads.get(ran.threadId))!.state;
    await storage.threads.claimState(ran.threadId, current, 'WAITING_FOR_INPUT');
    await kv.set(runLockKey(ran.threadId), ran.runId!); // a lock from before dispatch ids
    await chat.executeWithPolicy({ ...job, model: 'gpt-4o' });
    expect(queue.items).toHaveLength(2);
  });

  // Only a park's answer or expiry skips the redrive. Any other delivery that
  // meets its own run's lock keeps today's rule: it is redriven, and it fails
  // the run if the lock never clears.
  it('only a park\'s answer skips the redrive', async () => {
    const { chat, queue, kv, storage } = await makeRuntime(slowModel(), { runLockLeaseSeconds: 1, runMaxAttempts: 1 });
    const ran = await chat.run({ prompt: 'a' });
    const job = queue.items[0]!;
    const current = (await storage.threads.get(ran.threadId))!.state;
    await storage.threads.claimState(ran.threadId, current, 'WAITING_FOR_INPUT');
    await kv.set(runLockKey(ran.threadId), `${ran.runId}/earlier-delivery/w1`);
    await chat.executeWithPolicy({ ...job, model: 'gpt-4o' }); // redrive 1
    await chat.executeWithPolicy({ ...queue.items.at(-1)!, model: 'gpt-4o' }); // tries spent
    expect(queue.items).toHaveLength(2); // no more redrives
    expect(await kv.get(`agent:state:${ran.threadId}`)).toBe('FAILED'); // the old give-up
  });

  it('waits longer each time, up to the lease, before giving up', async () => {
    const { chat, queue, kv } = await makeRuntime(slowModel(), {
      runRedriveDelaySeconds: 1,
      runLockLeaseSeconds: 5,
      runMaxAttempts: 1,
    });
    const ran = await chat.run({ prompt: 'a' });
    await kv.set(runLockKey(ran.threadId), 'an-older-run/d/n');
    const job = { threadId: ran.threadId, runId: ran.runId, model: 'gpt-4o' };
    for (let i = 0; i < 5; i++) await chat.executeWithPolicy(job);
    // 1s, 2s, 4s; then, having waited 7s (over one lease) with its attempts
    // spent, the fourth arrival gives up.
    expect(queue.delays.slice(1)).toEqual([1, 2, 4]);
    expect(await kv.get(`agent:state:${ran.threadId}`)).toBe('FAILED');
  });
});

/** A run parked on two calls at once, both answered at the same moment, so
 *  two resume jobs wait together: two images that finished together. The
 *  resumed run then calls `build`, which waits until the test lets it go,
 *  so the run keeps working (and keeps its lock) as long as the test needs.
 *  With `holdSettle`, the first answer's tool also waits while the resume
 *  applies it, with the thread still WAITING. */
async function twinResumes(holdSettle: boolean) {
  const steps = [
    { calls: [{ id: 'c1', name: 'render' }, { id: 'c2', name: 'render' }] },
    { calls: [{ id: 'c3', name: 'build' }] },
    { text: 'built' },
  ];
  let call = 0;
  const model = new MockLanguageModelV1({
    provider: 'mock',
    modelId: 'mock-twins',
    doStream: async () => {
      const step: { text?: string; calls?: Array<{ id: string; name: string }> } = steps[Math.min(call++, steps.length - 1)]!;
      const chunks: LanguageModelV1StreamPart[] = [];
      if (step.text) chunks.push({ type: 'text-delta', textDelta: step.text });
      for (const c of step.calls ?? []) {
        chunks.push({ type: 'tool-call', toolCallType: 'function', toolCallId: c.id, toolName: c.name, args: '{}' });
      }
      chunks.push({
        type: 'finish',
        finishReason: step.calls ? 'tool-calls' : 'stop',
        usage: { promptTokens: 10, completionTokens: 5 },
      });
      return { stream: simulateReadableStream({ chunks }), rawCall: { rawPrompt: null, rawSettings: {} } };
    },
  });
  const gate = () => {
    let open!: () => void;
    const opened = new Promise<void>((resolve) => (open = resolve));
    return { open, opened };
  };
  const settling = gate();
  const letSettle = gate();
  const building = gate();
  const letBuild = gate();
  if (!holdSettle) letSettle.open();
  let settled = false;

  const storage = new MemoryStorage();
  const queue = new MemoryQueue();
  const kv = new MemoryKv();
  const admin = new MemoryAdminStore();
  // A short lease and redrive delay, so the second resume runs through its
  // whole redrive window while the first one is still working.
  const runtime = await setupAgentCore({
    storage, bus: new MemoryBus(), queue, kv, admin,
    resolveModel: () => ({ instance: () => model, contextWindow: 128_000 }),
    config: resolveConfig({
      stopPollMs: 20, hitlTtlMs: 60 * 60_000,
      runLockLeaseSeconds: 1, runRedriveDelaySeconds: 1, runMaxAttempts: 2,
    }),
  });
  const chat = runtime.createStreamTextAgent({
    name: 'chat',
    model: 'gpt-4o',
    tools: {
      render: tool({
        description: 'renders an image',
        inputSchema: z.object({}),
        execute: async (_args, opts: any): Promise<unknown> => {
          if (!opts.approval) throw parkForInput({ reason: 'job' });
          if (!settled) {
            settled = true;
            settling.open();
            await letSettle.opened;
          }
          return { url: 'https://cdn/x.png' };
        },
      }),
      build: tool({
        description: 'builds the page',
        inputSchema: z.object({}),
        execute: async (): Promise<unknown> => {
          building.open();
          await letBuild.opened;
          return 'ok';
        },
      }),
    },
  });

  const ran = await chat.run({ prompt: 'two images, then the page' });
  await runtime.worker.handleJob(queue.items[0]!);
  expect((await storage.threads.get(ran.threadId))!.state).toBe('WAITING_FOR_INPUT');
  for (const id of ['c1', 'c2']) {
    const res = await runtime.hitl.respond({ threadId: ran.threadId, toolCallId: id, approved: true });
    expect(res.delivered).toBe(true);
  }
  const resumes = queue.items.filter((j) => j.kind === 'resume');
  expect(resumes).toHaveLength(2); // one per answer

  /** The run's end: completed by the first resume, with no failure on record. */
  const finish = async (running: Promise<unknown>) => {
    expect((await storage.threads.get(ran.threadId))!.state).toBe('RUNNING'); // still working
    letBuild.open();
    await running;
    expect((await storage.threads.get(ran.threadId))!.state).toBe('COMPLETED');
    expect((await admin.runs.get(ran.runId!))?.error ?? '').toBe('');
  };
  return { runtime, queue, kv, ran, first: resumes[0]!, second: resumes[1]!, settling, letSettle, building, finish };
}

describe('two resumes for one run, at the same moment', () => {
  // The first resume takes the lock and carries the run on; the second meets
  // the lock while the thread still reads WAITING. It used to be redriven,
  // and once the run worked past the redrive window it failed the run with
  // "the run lock never cleared". Now it is dropped (the first used every
  // answer), and the run, working on past a real lease, finishes normally.
  it('the second never fails the run the first resumed', async () => {
    const t = await twinResumes(true);
    const running = t.runtime.worker.handleJob(t.first);
    await t.settling.opened;
    const before = t.queue.items.length;
    await t.runtime.worker.handleJob(t.second);
    // Dropped, with one delayed check left a lease later, in case the holder
    // dies before it looks again.
    expect(t.queue.items).toHaveLength(before + 1);
    expect(t.queue.items.at(-1)!.kind).toBe('resume');
    expect(t.queue.delays.at(-1)).toBe(2); // a second after the flag lapses
    t.letSettle.open();
    await t.building.opened;
    await sleep(1_200); // past the lease: only a renewal keeps the lock
    expect(parseLockValue(await t.kv.get(runLockKey(t.ran.threadId))).runId).toBe(t.ran.runId!);
    for (let i = 0; i < 20 && t.queue.items.length > before; i++) {
      const redrive = t.queue.items.pop()!;
      t.queue.delays.pop();
      await t.runtime.worker.handleJob(redrive);
      if (t.queue.items.length === before) break;
    }
    expect(t.queue.items).toHaveLength(before); // dropped in the end
    await t.finish(running);
  }, 10_000);

  // The same race, where the second resume first looks after the first has
  // moved the thread back to RUNNING: the park is used up, so the second is
  // dropped, not redriven.
  it('a resume for a run that already resumed is dropped', async () => {
    const t = await twinResumes(false);
    const running = t.runtime.worker.handleJob(t.first);
    await t.building.opened;
    const before = t.queue.items.length;
    await t.runtime.worker.handleJob(t.second);
    // On a RUNNING thread it leaves nothing behind: no park is left to pick up.
    expect(t.queue.items).toHaveLength(before);
    await t.finish(running);
  }, 10_000);

  // An answer that lands while the parking segment still holds the lock: its
  // resume is dropped, and the parking segment, once it has let go of the
  // lock, sees the park answered and queues the resume itself, at once
  // rather than a lease later.
  it('an answer that meets the parking segment is resumed by its look', async () => {
    /** Holds the next run-lock release until the test lets it go. */
    class GatedKv extends MemoryKv {
      hold?: { reached: () => void; until: Promise<void> };
      override async delIfValue(key: string, expected: string) {
        const hold = this.hold;
        if (hold && key.startsWith('agent:lock:')) {
          this.hold = undefined;
          hold.reached();
          await hold.until;
        }
        return super.delIfValue(key, expected);
      }
    }
    let call = 0;
    const model = new MockLanguageModelV1({
      provider: 'mock',
      modelId: 'mock-park',
      doStream: async () => {
        const first = call++ === 0;
        const chunks: LanguageModelV1StreamPart[] = first
          ? [{ type: 'tool-call', toolCallType: 'function', toolCallId: 'c1', toolName: 'render', args: '{}' }]
          : [{ type: 'text-delta', textDelta: 'rendered' }];
        chunks.push({
          type: 'finish', finishReason: first ? 'tool-calls' : 'stop', usage: { promptTokens: 10, completionTokens: 5 },
        });
        return { stream: simulateReadableStream({ chunks }), rawCall: { rawPrompt: null, rawSettings: {} } };
      },
    });
    const kv = new GatedKv();
    const queue = new MemoryQueue();
    const runtime = await setupAgentCore({
      storage: new MemoryStorage(), bus: new MemoryBus(), queue, kv, admin: new MemoryAdminStore(),
      resolveModel: () => ({ instance: () => model, contextWindow: 128_000 }),
      config: resolveConfig({ stopPollMs: 20, hitlTtlMs: 60 * 60_000 }),
    });
    let resumed = 0;
    const chat = runtime.createStreamTextAgent({
      name: 'chat',
      model: 'gpt-4o',
      tools: {
        render: tool({
          description: 'renders an image',
          inputSchema: z.object({}),
          execute: async (_args, opts: any): Promise<unknown> => {
            if (!opts.approval) throw parkForInput({ reason: 'job' });
            resumed++;
            return { url: 'https://cdn/x.png' };
          },
        }),
      },
    });
    const ran = await chat.run({ prompt: 'render' });
    let reached!: () => void;
    let letGo!: () => void;
    const atRelease = new Promise<void>((r) => (reached = r));
    kv.hold = { reached, until: new Promise<void>((r) => (letGo = r)) };
    const parking = runtime.worker.handleJob(queue.items[0]!);
    await atRelease; // parked, and still holding the lock

    expect(await kv.get(`agent:state:${ran.threadId}`)).toBe('WAITING_FOR_INPUT');
    const res = await runtime.hitl.respond({ threadId: ran.threadId, toolCallId: 'c1', approved: true });
    expect(res.delivered).toBe(true);
    const resume = queue.items.find((j) => j.kind === 'resume')!;
    await runtime.worker.handleJob(resume);
    expect(await kv.get(`agent:state:${ran.threadId}`)).toBe('WAITING_FOR_INPUT'); // dropped
    expect(resumed).toBe(0);

    letGo();
    await parking;
    const look = queue.items.findIndex((j, i) => j.kind === 'resume' && j !== resume && !queue.delays[i]);
    expect(look).toBeGreaterThan(-1); // the parking segment's look queued it, with no delay
    await runtime.worker.handleJob(queue.items[look]!);
    expect(await kv.get(`agent:state:${ran.threadId}`)).toBe('COMPLETED');
    expect(resumed).toBe(1);
  }, 10_000);
});
