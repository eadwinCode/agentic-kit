import { describe, expect, it } from 'bun:test';
import { simulateReadableStream, tool } from 'ai';
import type { LanguageModelV1StreamPart } from './v1-mock.js';
import { MockLanguageModelV1 } from './v1-mock.js';
import { z } from 'zod';
import { setupAgentCore } from '../src/runtime.js';
import { MemoryAdminStore } from '../src/admin/memory.js';
import { MemoryBus, MemoryKv, MemoryQueue, MemoryStorage } from '../src/adapters/memory.js';
import { markRequiresConfirmation } from '../src/core/engine.js';
import { resolveConfig, type AgentConfig } from '../src/core/types.js';
import {
  parkOnSession, sessionResultOf, startSession, spawnSubagent,
  type ParkOnSessionOptions, type SessionResult,
} from '../src/index.js';

// Sessions: a tool starts an agent run on its own sub-thread, parks on it,
// and runs again with its result. The same cases run in the Go package
// (sessions_test.go).

const finish = (reason: string) =>
  ({ type: 'finish', finishReason: reason, usage: { promptTokens: 10, completionTokens: 5 } }) as LanguageModelV1StreamPart;
const call = (id: string, name: string, args: unknown) =>
  ({ type: 'tool-call', toolCallType: 'function', toolCallId: id, toolName: name, args: JSON.stringify(args) }) as LanguageModelV1StreamPart;
const say = (text: string) => ({ type: 'text-delta', textDelta: text }) as LanguageModelV1StreamPart;
const text = (t: string) => [say(t), finish('stop')];
const calls = (id: string, name: string, args: unknown = {}) => [call(id, name, args), finish('tool-calls')];

type Step = LanguageModelV1StreamPart[] | Error;

function scripted(steps: Step[]) {
  const prompts: any[] = [];
  const tools: any[] = [];
  const model = new MockLanguageModelV1({
    provider: 'mock',
    modelId: 'mock',
    doStream: async ({ prompt, mode }: any) => {
      prompts.push(prompt);
      tools.push(mode?.tools ?? []);
      const s = steps[prompts.length - 1];
      if (!s) throw new Error(`no scripted step ${prompts.length}`);
      if (s instanceof Error) throw s;
      return { stream: simulateReadableStream({ chunks: s }), rawCall: { rawPrompt: null, rawSettings: {} } };
    },
  });
  return { model, prompts, tools };
}

async function setup(steps: Step[], opts: {
  park?: ParkOnSessionOptions; config?: Partial<AgentConfig>; noPark?: boolean; subagents?: boolean;
} = {}) {
  const { model, prompts, tools } = scripted(steps);
  const storage = new MemoryStorage();
  const bus = new MemoryBus();
  const queue = new MemoryQueue();
  const kv = new MemoryKv();
  const admin = new MemoryAdminStore();
  const config = resolveConfig({ stopPollMs: 20, runRetryBackoffMs: 1, hitlTtlMs: 3_600_000, ...opts.config });
  const runtime = await setupAgentCore({
    storage, bus, queue, kv, admin, config,
    resolveModel: () => ({ instance: () => model, contextWindow: 128_000 }),
  });
  const results: SessionResult[] = [];
  let starts = 0;
  const chat = runtime.createStreamTextAgent({
    name: 'chat',
    model: 'gpt-4o',
    ...(opts.subagents ? { subagents: true } : {}),
    tools: {
      design: tool({
        inputSchema: z.object({}),
        execute: async (_: unknown, o: any) => {
          const res = sessionResultOf(o);
          if (res) {
            results.push(res);
            return { built: true, state: res.state };
          }
          const h = await startSession(o, { name: 'hero:design', instructions: 'Build the hero section.' });
          starts++;
          if (opts.noPark) return { started: h.runId };
          throw parkOnSession(h, opts.park ?? {});
        },
      }),
      deploy: markRequiresConfirmation(tool({ inputSchema: z.object({}), execute: async () => 'ok' })),
      delegate: tool({
        inputSchema: z.object({}),
        execute: async (_: unknown, o: any) => spawnSubagent(o, { name: 'helper', instructions: 'answer' }),
      }),
    },
  });
  const drain = () => queue.drain((job) => runtime.worker.handleJob(job).then(() => undefined));
  const state = async (threadId: string) => (await storage.threads.get(threadId))!.state;
  const events = (threadId: string, type: string) =>
    bus.published.filter((e) => e.threadId === threadId && e.type === type);
  const sessions = (threadId: string) => runtime.listSessions(threadId);
  return { runtime, chat, storage, queue, kv, prompts, tools, results, starts: () => starts, drain, state, events, sessions, steps };
}

describe('sessions', () => {
  it('start, park, and run again with the result', async () => {
    const r = await setup([calls('c1', 'design'), text('hero built: big headline'), text('section done')]);
    const ran = await r.chat.run({ prompt: 'build the page', model: 'team-model' });
    await r.drain();

    expect(await r.state(ran.threadId)).toBe('COMPLETED');
    expect(r.starts()).toBe(1);
    expect(r.results).toHaveLength(1);
    const res = r.results[0]!;
    expect(res.state).toBe('completed');
    expect(res.text).toBe('hero built: big headline');
    expect(res.threadId).not.toBe(ran.threadId);
    expect(await r.state(res.threadId)).toBe('COMPLETED');

    // Hidden from the thread list.
    const threads = await r.runtime.listThreads();
    expect(threads.map((t) => t.id)).toEqual([ran.threadId]);
    // Its access is checked against the main thread.
    expect(await r.runtime.mainThreadOf(res.threadId)).toBe(ran.threadId);
    expect(await r.runtime.mainThreadOf(ran.threadId)).toBe(ran.threadId);

    // Linked to the main run, on its model.
    const rec = await r.runtime.admin.getRun(res.runId);
    expect(rec?.run.parentRunId).toBe(ran.runId);
    expect(rec?.run.depth).toBe(1);
    expect(rec?.run.model).toBe('team-model');

    const started = r.events(ran.threadId, 'SESSION_STARTED');
    expect(started).toHaveLength(1);
    expect((started[0]!.payload as any).toolCallId).toBe('c1');
    expect(r.events(ran.threadId, 'SESSION_COMPLETED')).toHaveLength(1);
    const list = await r.sessions(ran.threadId);
    expect(list.map((s) => s.state)).toEqual(['completed']);

    // Billing: the session's calls are on the main thread and run.
    const rows = r.storage.usage.recorded.filter((u) => u.agentId === res.runId);
    expect(rows).toHaveLength(1);
    expect(rows[0]!.threadId).toBe(ran.threadId);
    expect(rows[0]!.runId).toBe(ran.runId);
    expect(r.storage.usage.recorded.some((u) => u.threadId === res.threadId)).toBe(false);
  });

  it('the session waits on its own approval, answered on its thread', async () => {
    const r = await setup([calls('c1', 'design'), calls('s1', 'deploy'), text('deployed the hero'), text('all done')]);
    const ran = await r.chat.run({ prompt: 'go' });
    await r.drain();
    const [s] = await r.sessions(ran.threadId);
    expect(s!.state).toBe('waiting');
    expect(s!.approvals?.map((a) => a.toolName)).toEqual(['deploy']);
    expect(r.events(s!.threadId, 'INPUT_REQUIRED')).toHaveLength(1);
    expect(await r.state(ran.threadId)).toBe('WAITING_FOR_INPUT');

    const answer = await r.runtime.hitl.respond({ threadId: s!.threadId, toolCallId: 's1', approved: true });
    expect(answer.delivered).toBe(true);
    await r.drain();
    expect(r.results.map((x) => [x.state, x.text])).toEqual([['completed', 'deployed the hero']]);
    expect(await r.state(ran.threadId)).toBe('COMPLETED');
  });

  it('stopping the session gives the tool "cancelled"', async () => {
    const r = await setup([calls('c1', 'design'), calls('s1', 'deploy'), text('the session was stopped')]);
    const ran = await r.chat.run({ prompt: 'go' });
    await r.drain();
    const [s] = await r.sessions(ran.threadId);
    expect((await r.chat.stop(s!.threadId)).accepted).toBe(true);
    await r.drain();
    expect(r.results.map((x) => x.state)).toEqual(['cancelled']);
    expect(await r.state(ran.threadId)).toBe('COMPLETED');
    expect(r.events(ran.threadId, 'SESSION_FAILED')).toHaveLength(1);
  });

  it('stopping the main run stops its sessions', async () => {
    const r = await setup([calls('c1', 'design'), calls('s1', 'deploy')]);
    const ran = await r.chat.run({ prompt: 'go' });
    await r.drain();
    const [s] = await r.sessions(ran.threadId);
    expect((await r.chat.stop(ran.threadId)).accepted).toBe(true);
    await r.drain();
    expect(await r.state(s!.threadId)).toBe('CANCELLED');
    expect(r.results).toHaveLength(0);
  });

  it('a failed session is a result', async () => {
    const r = await setup([calls('c1', 'design'), new Error('boom'), text('the session failed')], {
      config: { runMaxAttempts: 1 },
    });
    const ran = await r.chat.run({ prompt: 'go' });
    await r.drain();
    expect(r.results.map((x) => x.state)).toEqual(['failed']);
    expect(r.results[0]!.error).toBeTruthy();
    expect(await r.state(ran.threadId)).toBe('COMPLETED');
  });

  it('a session past its TTL is stopped and the tool gets "timed_out"', async () => {
    const r = await setup([calls('c1', 'design'), calls('s1', 'deploy'), text('it took too long')], {
      park: { ttlMs: 30 }, config: { reclaimGraceMs: 0 },
    });
    const ran = await r.chat.run({ prompt: 'go' });
    await r.drain();
    const [s] = await r.sessions(ran.threadId);
    expect(r.results).toHaveLength(0);
    await new Promise((res) => setTimeout(res, 40));
    await r.runtime.worker.handleJob({ threadId: ran.threadId, runId: ran.runId!, model: 'gpt-4o', agent: 'chat', kind: 'expiry' });
    await r.drain();
    expect(r.results.map((x) => x.state)).toEqual(['timed_out']);
    expect(await r.state(s!.threadId)).toBe('CANCELLED');
    expect(await r.state(ran.threadId)).toBe('COMPLETED');
  });

  it('reports to the main thread when the tool did not park', async () => {
    const r = await setup([calls('c1', 'design'), text('started it'), text('background work done'), text('noted')], {
      noPark: true,
    });
    const ran = await r.chat.run({ prompt: 'go' });
    await r.drain();
    const msgs = r.storage.messages.store.get(ran.threadId)!;
    const report = msgs.find((m) => m.role === 'user' && JSON.stringify(m.content).includes('[session report]'));
    expect(report).toBeTruthy();
    expect(JSON.stringify(report!.content)).toContain('background work done');
    expect(await r.state(ran.threadId)).toBe('COMPLETED');
  });

  it('the main agent gets manageSessions and a session note once it has sessions', async () => {
    const r = await setup([calls('c1', 'design'), text('ok'), text('done')]);
    await r.chat.run({ prompt: 'go' });
    await r.drain();
    const names = (i: number) => (r.tools[i] as any[]).map((t) => t.name);
    expect(names(0)).not.toContain('manageSessions');
    expect(names(r.tools.length - 1)).toContain('manageSessions');
    const last = JSON.stringify(r.prompts[r.prompts.length - 1]);
    expect(last).toContain('Your sessions');
    expect(last).toContain('hero:design');
  });

  it('detachable: the result comes back later and "wake" runs the tool again', async () => {
    const r = await setup([
      calls('c1', 'design'), calls('s1', 'deploy'), text('the weather is fine'),
      text('hero deployed'), text('the hero is built'),
    ], { park: { detachable: true }, config: { detachedResults: 'wake' } });
    const ran = await r.chat.run({ prompt: 'go' });
    await r.drain();
    const [s] = await r.sessions(ran.threadId);
    expect((await r.chat.steer({ threadId: ran.threadId, prompt: "what's the weather?" })).accepted).toBe(true);
    await r.drain();
    expect(r.events(ran.threadId, 'PARK_DETACHED')).toHaveLength(1);
    expect(await r.state(ran.threadId)).toBe('COMPLETED');

    expect((await r.runtime.hitl.respond({ threadId: s!.threadId, toolCallId: 's1', approved: true })).delivered).toBe(true);
    await r.drain();
    expect(r.events(ran.threadId, 'PARK_RESULT_QUEUED')).toHaveLength(1);
    expect(r.results.map((x) => x.state)).toEqual(['completed']);
    expect(await r.state(ran.threadId)).toBe('COMPLETED');
  });

  it('spawnSubagent from a tool works like the built-in tool', async () => {
    const r = await setup([calls('c1', 'delegate'), text('child answer'), text('parent done')], { subagents: true });
    const ran = await r.chat.run({ prompt: 'go' });
    await r.drain();
    expect(await r.state(ran.threadId)).toBe('COMPLETED');
    const toolRows = r.storage.messages.store.get(ran.threadId)!.filter((m) => m.role === 'tool' && !m.agentId);
    expect(JSON.stringify(toolRows[0]!.content)).toContain('child answer');
  });
});

describe('session fixes', () => {
  async function kickoff(steps: Step[]) {
    const r = await setup(steps, { noPark: true });
    return r;
  }

  it('a stopped main run gets no session report', async () => {
    const r = await kickoff([calls('c1', 'design'), calls('c2', 'deploy')]);
    const ran = await r.chat.run({ prompt: 'go' });
    await r.runtime.worker.handleJob(r.queue.items.shift()!); // the main run, up to its park
    expect((await r.chat.stop(ran.threadId)).accepted).toBe(true);
    await r.drain();
    expect(await r.state(ran.threadId)).toBe('CANCELLED');
    const msgs = r.storage.messages.store.get(ran.threadId)!;
    expect(msgs.some((m) => JSON.stringify(m.content).includes('[session report]'))).toBe(false);
  });

  it('a session started earlier in a segment shows in the next step', async () => {
    const r = await kickoff([calls('c1', 'design'), text('started it'), text('bg done'), text('noted')]);
    await r.chat.run({ prompt: 'go' });
    await r.runtime.worker.handleJob(r.queue.items.shift()!);
    expect(JSON.stringify(r.prompts[1])).toContain('Your sessions');
  });
});
