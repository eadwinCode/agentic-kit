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

type Step = LanguageModelV1StreamPart[] | Error | (() => LanguageModelV1StreamPart[]);

function scripted(steps: Step[]) {
  const prompts: any[] = [];
  const tools: any[] = [];
  const model = new MockLanguageModelV1({
    provider: 'mock',
    modelId: 'mock',
    doStream: async ({ prompt, mode }: any) => {
      prompts.push(prompt);
      tools.push(mode?.tools ?? []);
      let s = steps[prompts.length - 1];
      if (typeof s === 'function') s = s();
      if (!s) throw new Error(`no scripted step ${prompts.length}`);
      if (s instanceof Error) throw s;
      return { stream: simulateReadableStream({ chunks: s }), rawCall: { rawPrompt: null, rawSettings: {} } };
    },
  });
  return { model, prompts, tools };
}

async function setup(steps: Step[], opts: {
  park?: ParkOnSessionOptions; config?: Partial<AgentConfig>; noPark?: boolean; subagents?: boolean;
  system?: unknown;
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
    ...(opts.system !== undefined ? { system: opts.system as any } : {}),
    tools: {
      // Starts a session only after the user approved it.
      designAfterOk: markRequiresConfirmation(tool({
        inputSchema: z.object({}),
        execute: async (_: unknown, o: any): Promise<unknown> => {
          const h = await startSession(o, { name: 'ok:design', instructions: 'Build it.' });
          throw parkOnSession(h);
        },
      })),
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
  it('the tool gets a placeholder at once; the session reports once when its task is done', async () => {
    const r = await setup([
      calls('c1', 'design'), text('started the hero'), // the main run goes on
      text('hero built: big headline'), // the session
      text('noted the hero'), // the main thread, woken by the report
    ]);
    const ran = await r.chat.run({ prompt: 'build the page', model: 'team-model' });
    await r.drain();

    expect(await r.state(ran.threadId)).toBe('COMPLETED');
    expect(r.starts()).toBe(1);
    // Nothing waits on the session: the tool never runs again.
    expect(r.results).toHaveLength(0);
    const msgs = r.storage.messages.store.get(ran.threadId)!;
    const placeholder = msgs.find((m) => m.role === 'tool' && JSON.stringify(m.content).includes('works on its own'));
    expect(placeholder).toBeTruthy();
    expect(r.events(ran.threadId, 'INPUT_REQUIRED')).toHaveLength(0);

    const [s] = await r.sessions(ran.threadId);
    expect(s!.state).toBe('completed');
    expect(await r.state(s!.threadId)).toBe('COMPLETED');
    // Hidden from the thread list; its access is checked against the main thread.
    expect((await r.runtime.listThreads()).map((t) => t.id)).toEqual([ran.threadId]);
    expect(await r.runtime.mainThreadOf(s!.threadId)).toBe(ran.threadId);
    expect(await r.runtime.mainThreadOf(ran.threadId)).toBe(ran.threadId);
    // Linked to the main run, on its model.
    const rec = await r.runtime.admin.getRun(s!.runId);
    expect(rec?.run.parentRunId).toBe(ran.runId);
    expect(rec?.run.depth).toBe(1);
    expect(rec?.run.model).toBe('team-model');
    expect(r.events(ran.threadId, 'SESSION_STARTED')).toHaveLength(1);
    expect(r.events(ran.threadId, 'SESSION_COMPLETED')).toHaveLength(1);

    // One report, as a chat message on the main thread.
    const reports = msgs.filter((m) => m.role === 'user' && JSON.stringify(m.content).includes('[session report]'));
    expect(reports).toHaveLength(1);
    expect(JSON.stringify(reports[0]!.content)).toContain('hero built: big headline');

    // Billing: the session's calls are on the main thread and run.
    const rows = r.storage.usage.recorded.filter((u) => u.agentId === s!.runId);
    expect(rows).toHaveLength(1);
    expect(rows[0]!.threadId).toBe(ran.threadId);
    expect(rows[0]!.runId).toBe(ran.runId);
    expect(r.storage.usage.recorded.some((u) => u.threadId === s!.threadId)).toBe(false);
  });

  it('a session waits on its own approval; the main thread does not', async () => {
    const r = await setup([
      calls('c1', 'design'), text('started it'),
      calls('s1', 'deploy'), text('deployed the hero'), // the session, before and after its approval
      text('noted'),
    ]);
    const ran = await r.chat.run({ prompt: 'go' });
    await r.drain();
    expect(await r.state(ran.threadId)).toBe('COMPLETED');
    const [s] = await r.sessions(ran.threadId);
    expect(s!.state).toBe('waiting');
    expect(s!.approvals?.map((a) => a.toolName)).toEqual(['deploy']);

    expect((await r.runtime.hitl.respond({ threadId: s!.threadId, toolCallId: 's1', approved: true })).delivered).toBe(true);
    await r.drain();
    const msgs = r.storage.messages.store.get(ran.threadId)!;
    const report = msgs.find((m) => m.role === 'user' && JSON.stringify(m.content).includes('[session report]'));
    expect(JSON.stringify(report?.content)).toContain('deployed the hero');
  });

  it('a stopped session reports it was cancelled', async () => {
    const r = await setup([calls('c1', 'design'), text('started it'), calls('s1', 'deploy'), text('noted')]);
    const ran = await r.chat.run({ prompt: 'go' });
    await r.drain();
    const [s] = await r.sessions(ran.threadId);
    expect((await r.chat.stop(s!.threadId)).accepted).toBe(true);
    await r.drain();
    expect(r.events(ran.threadId, 'SESSION_FAILED')).toHaveLength(1);
    const msgs = r.storage.messages.store.get(ran.threadId)!;
    expect(msgs.some((m) => m.role === 'user' && JSON.stringify(m.content).includes('ended: cancelled'))).toBe(true);
  });

  it('stopping the main run stops its sessions', async () => {
    // The main run parks on its own approval while its session parks on one.
    const r = await setup([calls('c1', 'design'), calls('m2', 'deploy'), calls('s1', 'deploy')]);
    const ran = await r.chat.run({ prompt: 'go' });
    await r.drain();
    const [s] = await r.sessions(ran.threadId);
    expect(await r.state(ran.threadId)).toBe('WAITING_FOR_INPUT');
    expect((await r.chat.stop(ran.threadId)).accepted).toBe(true);
    await r.drain();
    expect(await r.state(s!.threadId)).toBe('CANCELLED');
  });

  it('a failed session reports it failed', async () => {
    const r = await setup([calls('c1', 'design'), text('started it'), new Error('boom'), text('noted')], {
      config: { runMaxAttempts: 1 },
    });
    const ran = await r.chat.run({ prompt: 'go' });
    await r.drain();
    expect(r.events(ran.threadId, 'SESSION_FAILED')).toHaveLength(1);
    const msgs = r.storage.messages.store.get(ran.threadId)!;
    expect(msgs.some((m) => m.role === 'user' && JSON.stringify(m.content).includes('ended: failed'))).toBe(true);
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

  it('the main agent gets manageSessions and a session note, in later runs too', async () => {
    const r = await setup([calls('c1', 'design'), text('ok'), text('done'), text('noted')]);
    await r.chat.run({ prompt: 'go' });
    await r.drain();
    const names = (i: number) => (r.tools[i] as any[]).map((t) => t.name);
    expect(names(0)).not.toContain('manageSessions');
    // The run the report woke is not the one that started the session.
    expect(names(r.tools.length - 1)).toContain('manageSessions');
    const last = JSON.stringify(r.prompts[r.prompts.length - 1]);
    expect(last).toContain('Your sessions');
    expect(last).toContain('hero:design');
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

  it('a session still reports to a main thread the user stopped, and wakes it', async () => {
    const r = await kickoff([calls('c1', 'design'), calls('c2', 'deploy'), text('noted')]);
    const ran = await r.chat.run({ prompt: 'go' });
    await r.runtime.worker.handleJob(r.queue.items.shift()!); // the main run, up to its park
    expect((await r.chat.stop(ran.threadId)).accepted).toBe(true);
    await r.drain();
    const msgs = r.storage.messages.store.get(ran.threadId)!;
    expect(msgs.some((m) => JSON.stringify(m.content).includes('ended: cancelled'))).toBe(true);
    expect(await r.state(ran.threadId)).toBe('COMPLETED');
  });

  it('a session started earlier in a segment shows in the next step', async () => {
    const r = await kickoff([calls('c1', 'design'), text('started it'), text('bg done'), text('noted')]);
    await r.chat.run({ prompt: 'go' });
    await r.runtime.worker.handleJob(r.queue.items.shift()!);
    expect(JSON.stringify(r.prompts[1])).toContain('Your sessions');
  });

  it('a new run on an ended session carries it on, with no report of its own', async () => {
    const r = await setup([
      calls('c1', 'design'), text('started it'), text('v1: long headline'), text('noted v1'),
      text('v2: short headline'), // the session, carried on
    ]);
    const ran = await r.chat.run({ prompt: 'go' });
    await r.drain();
    const [s] = await r.sessions(ran.threadId);
    expect(s!.state).toBe('completed');

    const again = await r.chat.run({ threadId: s!.threadId, prompt: 'make the headline shorter' });
    expect(again.accepted).toBe(true);
    expect(again.runId).not.toBe(s!.runId);
    await r.drain();

    const resumed = r.events(ran.threadId, 'SESSION_RESUMED');
    expect(resumed).toHaveLength(1);
    const [s2] = await r.sessions(ran.threadId);
    expect(s2!.runId).toBe(again.runId!);
    expect(s2!.state).toBe('completed');
    const rec = await r.runtime.admin.getRun(again.runId!);
    expect(rec?.run.parentRunId).toBe(ran.runId);
    // Only the first task reported by itself.
    const msgs = r.storage.messages.store.get(ran.threadId)!;
    expect(msgs.filter((m) => m.role === 'user' && JSON.stringify(m.content).includes('[session report]'))).toHaveLength(1);
    // Billed to the main thread, not the session thread.
    expect(r.storage.usage.recorded.some((u) => u.agentId === again.runId && u.threadId === ran.threadId)).toBe(true);
    expect(r.storage.usage.recorded.some((u) => u.threadId === s!.threadId)).toBe(false);
  });

  it('a session whose main run was stopped is not carried on', async () => {
    const r = await setup([calls('c1', 'design'), calls('m2', 'deploy'), calls('s1', 'deploy')]);
    const ran = await r.chat.run({ prompt: 'go' });
    await r.drain();
    const [s] = await r.sessions(ran.threadId);
    expect((await r.chat.stop(ran.threadId)).accepted).toBe(true);
    await r.drain();
    const again = await r.chat.run({ threadId: s!.threadId, prompt: 'carry on' });
    expect(again.accepted).toBe(false);
    expect(again.reason).toBe('session_closed');
  });

  it('a session has reportToMain and the session prompt; the main thread has neither', async () => {
    const r = await setup([
      calls('c1', 'design'), text('started it'),
      calls('r1', 'reportToMain', { status: 'working', text: 'halfway there' }), text('v1'),
      text('extra'), text('extra'), text('extra'),
    ]);
    const ran = await r.chat.run({ prompt: 'go' });
    await r.drain();
    const names = (i: number) => (r.tools[i] as any[]).map((t) => t.name);
    expect(names(0)).not.toContain('reportToMain');
    expect(names(2)).toContain('reportToMain');
    expect(JSON.stringify(r.prompts[0])).not.toContain('You are a session');
    expect(JSON.stringify(r.prompts[2])).toContain('You are a session');

    const sent = r.events(ran.threadId, 'SESSION_STATUS');
    expect(sent).toHaveLength(1);
    expect((sent[0]!.payload as any).status).toBe('working');
    expect((sent[0]!.payload as any).text).toBe('halfway there');
    const msgs = r.storage.messages.store.get(ran.threadId)!;
    expect(msgs.some((m) => m.role === 'user' && JSON.stringify(m.content).includes('[session status]'))).toBe(true);
  });

  it('reportToMain refuses an empty text or an unknown status, and sends nothing', async () => {
    const r = await setup([
      calls('c1', 'design'), text('started it'),
      calls('r1', 'reportToMain', { text: '   ' }),
      calls('r2', 'reportToMain', { status: 'nope', text: 'x' }),
      text('v1'), text('noted'),
    ]);
    const ran = await r.chat.run({ prompt: 'go' });
    await r.drain();
    expect(r.events(ran.threadId, 'SESSION_STATUS')).toHaveLength(0);
    expect(JSON.stringify(r.prompts[3])).toContain('text is empty');
  });

  it('carrying a session on is refused past sessionMaxConcurrent', async () => {
    const r = await setup([
      calls('c1', 'design'), text('started it'), // main
      text('v1'), // session A ends
      calls('c2', 'design'), text('noted'), // the report wakes main: it starts B
      calls('s1', 'deploy'), // session B waits
    ], { config: { sessionMaxConcurrent: 1 } });
    const ran = await r.chat.run({ prompt: 'go' });
    await r.drain();
    const list = await r.sessions(ran.threadId);
    expect(list.map((s) => s.state)).toEqual(['completed', 'waiting']);
    const again = await r.chat.run({ threadId: list[0]!.threadId, prompt: 'carry on' });
    expect(again.accepted).toBe(false);
    expect(again.reason).toBe('session_limit');
  });

  it('manageSessions resume carries an ended session on', async () => {
    // The step is built when it runs: by then the session's run id is known.
    const at: { started?: () => string } = {};
    const r = await setup([
      calls('c1', 'design'), text('started it'), text('v1'),
      // The run the report woke tells the session to carry on.
      () => calls('m1', 'manageSessions', { action: 'resume', runId: at.started!(), message: 'again please' }),
      text('main done'), text('v2'), text('extra'),
    ]);
    const ran = await r.chat.run({ prompt: 'go' });
    at.started = () => (r.events(ran.threadId, 'SESSION_STARTED')[0]!.payload as any).runId;
    await r.drain();
    expect(r.events(ran.threadId, 'SESSION_RESUMED')).toHaveLength(1);
    const [s] = await r.sessions(ran.threadId);
    expect(s!.runId).not.toBe(at.started());
  });

  it('manageSessions resume on a session still going queues the message', async () => {
    const at: { started?: () => string } = {};
    const r = await setup([
      calls('c1', 'design'), text('started it'), calls('s1', 'deploy'), // the session waits
      () => calls('m1', 'manageSessions', { action: 'resume', runId: at.started!(), message: 'go on' }),
      text('sent'),
    ]);
    const ran = await r.chat.run({ prompt: 'go' });
    at.started = () => (r.events(ran.threadId, 'SESSION_STARTED')[0]!.payload as any).runId;
    await r.drain();
    await r.chat.run({ threadId: ran.threadId, prompt: 'tell it to go on' });
    await r.drain();
    const msgs = r.storage.messages.store.get(ran.threadId)!;
    const result = msgs.find((m) => m.role === 'tool' && JSON.stringify(m.content).includes('manageSessions'));
    expect(JSON.stringify(result!.content)).toContain('steered');
    expect(r.events(ran.threadId, 'SESSION_RESUMED')).toHaveLength(0);
  });

  it('a report is stored as the session agent\'s, and the model reads its text', async () => {
    const r = await setup([calls('c1', 'design'), text('started it'), text('built it'), text('noted')]);
    const ran = await r.chat.run({ prompt: 'go' });
    await r.drain();
    const msgs = r.storage.messages.store.get(ran.threadId)!;
    const report = msgs.find((m) => Array.isArray(m.content) && (m.content as any[])[0]?.type === 'session-report')!;
    expect(report.role).toBe('user');
    expect((report.content as any[])[0]).toMatchObject({ session: 'hero:design', status: 'completed' });
    expect(JSON.stringify(r.prompts[3])).toContain('[session report]');
  });

  it('a carried-on session keeps its own model and bills its own run', async () => {
    const r = await setup([calls('c1', 'design'), text('started it'), text('v1'), text('noted'), text('v2')]);
    const ran = await r.chat.run({ prompt: 'go' });
    await r.drain();
    const [s] = await r.sessions(ran.threadId);
    const first = await r.runtime.admin.getRun(s!.runId);
    // The caller names another model, as a UI's model picker would.
    const again = await r.chat.run({ threadId: s!.threadId, prompt: 'again', model: 'gpt-4o-mini' });
    expect(again.accepted).toBe(true);
    await r.drain();
    const second = await r.runtime.admin.getRun(again.runId!);
    expect(second?.run.model).toBe(first?.run.model);
    const links = r.events(s!.threadId, 'SESSION_LINK');
    expect((links.at(-1)!.payload as any).billingRunId).toBe(again.runId);
    expect((links[0]!.payload as any).billingRunId).toBe(ran.runId);
  });

  it('a session the user stopped by itself can carry on', async () => {
    const r = await setup([calls('c1', 'design'), text('started it'), calls('s1', 'deploy'), text('noted'), text('back')]);
    const ran = await r.chat.run({ prompt: 'go' });
    await r.drain();
    const [s] = await r.sessions(ran.threadId);
    expect((await r.chat.stop(s!.threadId)).accepted).toBe(true);
    await r.drain();
    const again = await r.chat.run({ threadId: s!.threadId, prompt: 'carry on' });
    expect(again.accepted).toBe(true);
  });

  it('a tool behind an approval can start a session', async () => {
    const r = await setup([calls('c1', 'designAfterOk'), text('started it'), text('built it'), text('noted')]);
    const ran = await r.chat.run({ prompt: 'go' });
    await r.drain();
    expect(await r.state(ran.threadId)).toBe('WAITING_FOR_INPUT');
    expect((await r.runtime.hitl.respond({ threadId: ran.threadId, toolCallId: 'c1', approved: true })).delivered).toBe(true);
    await r.drain();
    const msgs = r.storage.messages.store.get(ran.threadId)!;
    expect(msgs.some((m) => m.role === 'tool' && JSON.stringify(m.content).includes('works on its own'))).toBe(true);
    expect(msgs.some((m) => m.role === 'user' && JSON.stringify(m.content).includes('built it'))).toBe(true);
  });

  it('a carry-on run that is never queued ends the session, not leaves it running', async () => {
    const r = await setup([calls('c1', 'design'), text('started it'), text('v1'), text('noted')]);
    const ran = await r.chat.run({ prompt: 'go' });
    await r.drain();
    const [s] = await r.sessions(ran.threadId);
    const enqueue = r.queue.enqueue.bind(r.queue);
    r.queue.enqueue = async () => { throw new Error('queue down'); };
    const again = await r.chat.run({ threadId: s!.threadId, prompt: 'carry on' });
    r.queue.enqueue = enqueue;
    expect(again.accepted).toBe(false);
    const [s2] = await r.sessions(ran.threadId);
    expect(s2!.state).toBe('failed');
  });

  it('stopping the main thread stops sessions an earlier run started', async () => {
    const r = await setup([
      calls('c1', 'design'), text('started it'), calls('s1', 'deploy'), // the session waits
      calls('m2', 'deploy'), // a later main run waits too
      text('noted'), // the main thread, woken by the stopped session's report
    ]);
    const ran = await r.chat.run({ prompt: 'go' });
    await r.drain();
    const [s] = await r.sessions(ran.threadId);
    await r.chat.run({ threadId: ran.threadId, prompt: 'deploy too' });
    await r.drain();
    expect((await r.chat.stop(ran.threadId)).accepted).toBe(true);
    await r.drain();
    expect(await r.state(s!.threadId)).toBe('CANCELLED');
    // The stopped session still reports, and wakes the main thread.
    expect(JSON.stringify(r.prompts.at(-1))).toContain('ended: cancelled');
  });

  it('sessionMaxConcurrent counts the whole thread', async () => {
    const r = await setup([
      calls('c1', 'design'), text('started it'), calls('s1', 'deploy'), // the session waits
      calls('c2', 'design'), text('could not start another'), // a later main run
    ], { config: { sessionMaxConcurrent: 1 } });
    const ran = await r.chat.run({ prompt: 'go' });
    await r.drain();
    await r.chat.run({ threadId: ran.threadId, prompt: 'one more section' });
    await r.drain();
    expect(r.events(ran.threadId, 'SESSION_STARTED')).toHaveLength(1);
    expect(JSON.stringify(r.prompts[4])).toContain('sessionMaxConcurrent');
  });

  it('a session keeps its agent\'s own system prompt, given as messages', async () => {
    const r = await setup([calls('c1', 'design'), text('started it'), text('v1'), text('noted')], {
      system: [{ role: 'system', content: 'You write tidy HTML.' }],
    });
    await r.chat.run({ prompt: 'go' });
    await r.drain();
    const session = JSON.stringify(r.prompts[2]);
    expect(session).toContain('You are a session');
    expect(session).toContain('You write tidy HTML.');
  });

  it('the session note lists live sessions and only the last few ended ones', async () => {
    const { sessionNote } = await import('../src/core/session.js');
    const one = (i: number, state: string) => ({ name: `s${i}`, threadId: `t${i}`, runId: `r${i}`, toolCallId: `c${i}`, state });
    const note = sessionNote([...Array.from({ length: 8 }, (_, i) => one(i, 'completed')), one(8, 'running')]);
    expect(note).toContain('s8');
    expect(note).not.toContain('- s0:');
    expect(note).toContain('s7');
    expect(note).toContain('3 older ended sessions not shown');
  });
});
