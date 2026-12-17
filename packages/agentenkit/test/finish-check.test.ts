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
import type { CheckCostBudgetExhaustedFn, FinishCheckFn, FinishCheckInfo, Pricer, RuntimeOptions } from '../src/ports/runtime.js';
import { HOST_NOTE_TYPE } from '../src/index.js';
import { promptMessages } from '../src/core/messages.js';
import * as pricing from '../src/pricing.js';

// The finish check (beforeFinish): a host note before the run ends on a final
// answer, and one more step to act on it. The same cases run in the Go
// package (finish_check_test.go).

interface Step {
  text?: string;
  toolCalls?: Array<{ toolCallId: string; toolName: string }>;
  delayMs?: number;
  error?: string;
}

function scriptedModel(steps: Step[]) {
  let call = 0;
  const prompts: any[][] = [];
  const model = new MockLanguageModelV1({
    provider: 'mock',
    modelId: 'mock-scripted',
    doStream: async ({ abortSignal, prompt }: any) => {
      prompts.push(prompt);
      const s = steps[Math.min(call++, steps.length - 1)]!;
      if (s.delayMs) {
        await new Promise<void>((resolve, reject) => {
          const timer = setTimeout(resolve, s.delayMs);
          abortSignal?.addEventListener('abort', () => {
            clearTimeout(timer);
            reject(Object.assign(new Error('aborted'), { name: 'AbortError' }));
          });
        });
      }
      if (s.error) throw new Error(s.error);
      const chunks: LanguageModelV1StreamPart[] = [];
      if (s.text) chunks.push({ type: 'text-delta', textDelta: s.text });
      for (const c of s.toolCalls ?? []) {
        chunks.push({ type: 'tool-call', toolCallType: 'function', toolCallId: c.toolCallId, toolName: c.toolName, args: '{}' });
      }
      chunks.push({
        type: 'finish', finishReason: s.toolCalls?.length ? 'tool-calls' : 'stop',
        usage: { promptTokens: 10, completionTokens: 5 },
      });
      return { stream: simulateReadableStream({ chunks }), rawCall: { rawPrompt: null, rawSettings: {} } };
    },
  });
  return { model, calls: () => call, prompts };
}

async function makeRuntime(
  steps: Step[],
  opts: { config?: Partial<AgentConfig>; pricer?: Pricer; checkCostBudgetExhausted?: CheckCostBudgetExhaustedFn } = {},
) {
  const { model, calls, prompts } = scriptedModel(steps);
  const storage = new MemoryStorage();
  const bus = new MemoryBus();
  const queue = new MemoryQueue();
  const deps: RuntimeOptions = {
    storage, bus, queue, kv: new MemoryKv(), admin: new MemoryAdminStore(),
    resolveModel: () => ({ instance: () => model, contextWindow: 128_000 }),
    config: resolveConfig({ stopPollMs: 5, runRetryBackoffMs: 0, ...opts.config }),
    ...(opts.pricer ? { pricer: opts.pricer } : {}),
    ...(opts.checkCostBudgetExhausted ? { checkCostBudgetExhausted: opts.checkCostBudgetExhausted } : {}),
  };
  const runtime = await setupAgentCore(deps);
  const handleNext = async () => {
    const job = queue.items.shift();
    queue.delays.shift();
    if (!job) throw new Error('no job queued');
    await runtime.worker.handleJob(job);
  };
  const events = (threadId: string, type: string) =>
    bus.published.filter((e) => e.threadId === threadId && e.type === type);
  const lastTerminal = (threadId: string) =>
    events(threadId, 'STATE_CHANGE')
      .map((e) => e.payload as Record<string, unknown>)
      .filter((p) => ['COMPLETED', 'FAILED', 'CANCELLED'].includes(p.state as string))
      .at(-1);
  const state = async (threadId: string) => (await storage.threads.get(threadId))!.state;
  const rows = (threadId: string) => storage.messages.list(threadId);
  const hostNotes = async (threadId: string) =>
    (await rows(threadId)).flatMap((m) =>
      Array.isArray(m.content) ? (m.content as any[]).filter((p) => p?.type === HOST_NOTE_TYPE).map((p) => ({ ...p, role: m.role })) : []);
  return { runtime, queue, calls, prompts, handleNext, events, lastTerminal, state, rows, hostNotes };
}

/** A beforeFinish hook that records what it saw and answers with `note`. */
function finishSpy(note: string | undefined, fail?: Error) {
  const seen: FinishCheckInfo[] = [];
  const check: FinishCheckFn = (info) => {
    seen.push(info);
    if (fail) throw fail;
    return note;
  };
  return { seen, check };
}

/** The text of the last user turn of a model request (v1 prompt shape). */
const lastUserText = (prompt: any[]) => {
  const turn = [...prompt].reverse().find((m) => m.role === 'user');
  return (turn?.content ?? []).map((p: any) => p.text ?? '').join('');
};

const wipe = markRequiresConfirmation(tool({ inputSchema: z.object({}), execute: async () => 'wiped' }));
const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

describe('finish check (beforeFinish)', () => {
  it('a note gives the model one more step', async () => {
    const r = await makeRuntime([
      { text: 'all done' },
      { toolCalls: [{ toolCallId: 'c1', toolName: 'mark_done' }] },
      { text: 'marked and done' },
    ]);
    const spy = finishSpy("Before you finish: mark your workflow's items done.");
    let marked = 0;
    const markDone = tool({ inputSchema: z.object({}), execute: async () => { marked += 1; return 'ok'; } });
    const chat = r.runtime.createStreamTextAgent({ name: 'chat', beforeFinish: spy.check, tools: { mark_done: markDone } });
    const ran = await chat.run({ prompt: 'build it', state: { orgId: 'acme' } });
    await r.handleNext();

    // One note, one more turn of work. The default cap is one note, so the
    // second answer ends the run.
    expect(r.calls()).toBe(3);
    expect(marked).toBe(1);
    expect(spy.seen).toHaveLength(1);
    expect(spy.seen[0]).toMatchObject({
      runId: ran.runId, threadId: ran.threadId, state: { orgId: 'acme' }, text: 'all done', steps: 1, check: 1,
    });

    // Stored as a host note on a user row, after the first answer.
    expect((await r.rows(ran.threadId)).map((m) => m.role)).toEqual(['user', 'assistant', 'user', 'assistant', 'tool', 'assistant']);
    const notes = await r.hostNotes(ran.threadId);
    expect(notes).toEqual([{
      type: 'host-note', text: "Before you finish: mark your workflow's items done.", source: 'finish-check',
      runId: ran.runId, role: 'user',
    }]);
    // The model reads it as a short user turn.
    expect(lastUserText(r.prompts[1]!)).toBe("Before you finish: mark your workflow's items done.");
    // Clients hear of it like any appended row, and can hide it by its type.
    const appended = r.events(ran.threadId, 'MESSAGE_APPENDED')
      .filter((e) => ((e.payload as any).content as any[])?.[0]?.type === HOST_NOTE_TYPE);
    expect(appended).toHaveLength(1);
    expect(r.lastTerminal(ran.threadId)?.state).toBe('COMPLETED');

    // Read back from storage, the note goes to the model as text.
    const prompt = promptMessages(await r.rows(ran.threadId));
    expect(prompt[2]).toEqual({ role: 'user', content: notes.map(({ role: _r, ...p }) => p) });
  });

  it('no hook changes nothing', async () => {
    const r = await makeRuntime([{ text: 'done' }, { text: 'never' }]);
    const chat = r.runtime.createStreamTextAgent({ name: 'chat' });
    const ran = await chat.run({ prompt: 'hi' });
    await r.handleNext();
    expect(r.calls()).toBe(1);
    expect((await r.rows(ran.threadId)).map((m) => m.role)).toEqual(['user', 'assistant']);
    expect(r.lastTerminal(ran.threadId)?.state).toBe('COMPLETED');
  });

  for (const [name, spy] of [
    ['an empty note', finishSpy('  ')],
    ['no note', finishSpy(undefined)],
    ['a throw', finishSpy('ignored', new Error('workflow store down'))],
  ] as const) {
    it(`${name} ends the run`, async () => {
      const r = await makeRuntime([{ text: 'done' }, { text: 'never' }]);
      const chat = r.runtime.createStreamTextAgent({ name: 'chat', beforeFinish: spy.check });
      const ran = await chat.run({ prompt: 'hi' });
      await r.handleNext();
      expect(r.calls()).toBe(1);
      expect(await r.hostNotes(ran.threadId)).toHaveLength(0);
      expect(r.lastTerminal(ran.threadId)?.state).toBe('COMPLETED');
    });
  }

  for (const [max, calls] of [[undefined, 2], [1, 2], [3, 4]] as const) {
    it(`the cap holds (maxFinishChecks ${max})`, async () => {
      const r = await makeRuntime(['a', 'b', 'c', 'd', 'e', 'f'].map((text) => ({ text })));
      const spy = finishSpy('check your workflow');
      const chat = r.runtime.createStreamTextAgent({
        name: 'chat', beforeFinish: spy.check, ...(max !== undefined ? { maxFinishChecks: max } : {}),
      });
      const ran = await chat.run({ prompt: 'hi' });
      await r.handleNext();
      expect(r.calls()).toBe(calls);
      expect(await r.hostNotes(ran.threadId)).toHaveLength(calls - 1);
      expect(spy.seen.map((s) => s.check)).toEqual(Array.from({ length: calls - 1 }, (_, i) => i + 1));
    });
  }

  // The cap is per run, not per segment.
  it('the cap holds across a park', async () => {
    const r = await makeRuntime([
      { text: 'done' },
      { toolCalls: [{ toolCallId: 'c1', toolName: 'wipe' }] },
      { text: 'done again' },
      { text: 'never' },
    ], { config: { hitlTtlMs: 60 * 60_000 } });
    const spy = finishSpy('check your workflow');
    const chat = r.runtime.createStreamTextAgent({ name: 'chat', beforeFinish: spy.check, tools: { wipe } });
    const ran = await chat.run({ prompt: 'go' });
    await r.handleNext();
    expect(await r.state(ran.threadId)).toBe('WAITING_FOR_INPUT');
    expect(spy.seen).toHaveLength(1);
    await r.runtime.hitl.respond({ threadId: ran.threadId, toolCallId: 'c1', approved: true });
    await r.handleNext();
    expect(r.calls()).toBe(3);
    expect(spy.seen).toHaveLength(1); // the run has its note already
    expect(await r.hostNotes(ran.threadId)).toHaveLength(1);
    expect(r.lastTerminal(ran.threadId)?.state).toBe('COMPLETED');
  });

  describe('never on a park, a stop, a failure or a budget', () => {
    it('parked', async () => {
      const r = await makeRuntime([{ toolCalls: [{ toolCallId: 'c1', toolName: 'wipe' }] }], { config: { hitlTtlMs: 60 * 60_000 } });
      const spy = finishSpy('check');
      const chat = r.runtime.createStreamTextAgent({ name: 'chat', beforeFinish: spy.check, tools: { wipe } });
      const ran = await chat.run({ prompt: 'go' });
      await r.handleNext();
      expect(await r.state(ran.threadId)).toBe('WAITING_FOR_INPUT');
      expect(spy.seen).toHaveLength(0);
    });

    it('failed', async () => {
      const r = await makeRuntime([{ error: 'provider down' }], { config: { runMaxAttempts: 1 } });
      const spy = finishSpy('check');
      const chat = r.runtime.createStreamTextAgent({ name: 'chat', beforeFinish: spy.check });
      const ran = await chat.run({ prompt: 'go' });
      await r.handleNext();
      expect(await r.state(ran.threadId)).toBe('FAILED');
      expect(spy.seen).toHaveLength(0);
    });

    it('stopped', async () => {
      const r = await makeRuntime([{ text: 'slow', delayMs: 500 }]);
      const spy = finishSpy('check');
      const chat = r.runtime.createStreamTextAgent({ name: 'chat', beforeFinish: spy.check });
      const ran = await chat.run({ prompt: 'hi' });
      const working = r.handleNext();
      await sleep(30);
      expect((await chat.stop(ran.threadId)).accepted).toBe(true);
      await working;
      expect(await r.state(ran.threadId)).toBe('CANCELLED');
      expect(spy.seen).toHaveLength(0);
    });

    it('max steps', async () => {
      const r = await makeRuntime([{ text: 'done' }, { text: 'never' }], { config: { maxSteps: 1, subagentMaxSteps: 1 } });
      const spy = finishSpy('check');
      const chat = r.runtime.createStreamTextAgent({ name: 'chat', beforeFinish: spy.check });
      const ran = await chat.run({ prompt: 'hi' });
      await r.handleNext();
      expect(r.calls()).toBe(1);
      expect(spy.seen).toHaveLength(0); // no step left to take
      expect(await r.hostNotes(ran.threadId)).toHaveLength(0);
    });

    it('cost budget', async () => {
      const r = await makeRuntime([
        { toolCalls: [{ toolCallId: 'c1', toolName: 'probe' }] },
        { text: 'done' },
        { text: 'never' },
      ], { pricer: pricing.table({ mock: { inputPerMillion: 10, outputPerMillion: 30 } }) });
      const spy = finishSpy('check');
      const probe = tool({ inputSchema: z.object({}), execute: async () => 'ok' });
      const chat = r.runtime.createStreamTextAgent({ name: 'chat', model: 'mock', beforeFinish: spy.check, tools: { probe } });
      // 400 micros: the first step (250) stays under, the answer crosses it.
      const ran = await chat.run({ prompt: 'hi', costBudgetMicros: 400 });
      await r.handleNext();
      expect(r.calls()).toBe(2);
      expect(spy.seen).toHaveLength(0);
      expect(r.lastTerminal(ran.threadId)?.stopReason).toBe('cost_budget');
    });
  });

  // A budget check the host replaced is asked again, with willContinue set,
  // before the step the note asks for: it may skip its read on a final step.
  it('the extra step passes the budget check', async () => {
    const asked: boolean[] = [];
    const r = await makeRuntime([{ text: 'done' }, { text: 'never' }], {
      checkCostBudgetExhausted: (c) => { asked.push(c.willContinue); return c.willContinue; },
    });
    const spy = finishSpy('check');
    const chat = r.runtime.createStreamTextAgent({ name: 'chat', beforeFinish: spy.check });
    const ran = await chat.run({ prompt: 'hi' });
    await r.handleNext();
    expect(r.calls()).toBe(1);
    expect(spy.seen).toHaveLength(1);
    expect(asked).toEqual([false, true]);
    expect(await r.hostNotes(ran.threadId)).toHaveLength(0); // no note without a step to read it
    // The run ended on its own answer: a normal finish, not a budget stop.
    expect(r.lastTerminal(ran.threadId)).toMatchObject({ state: 'COMPLETED', stopReason: 'completed' });
  });

  // A message waiting in the inbox keeps the run going on its own: the check
  // waits for the answer to it, so the one note is not spent next to it.
  it('waits for a message in the inbox', async () => {
    const r = await makeRuntime([{ text: 'first answer' }, { text: 'second answer' }, { text: 'after the note' }, { text: 'never' }]);
    const spy = finishSpy('check your workflow');
    let sent = false;
    let threadId = '';
    const chat: any = r.runtime.createStreamTextAgent({
      name: 'chat', beforeFinish: spy.check,
      prepareStep: async (_t, _s, messages) => {
        if (!sent) {
          sent = true;
          expect((await chat.steer({ threadId, prompt: 'and one more thing' })).accepted).toBe(true);
        }
        return messages;
      },
    });
    const ran = await chat.run({ prompt: 'hi' });
    threadId = ran.threadId;
    await r.handleNext();

    expect(r.calls()).toBe(3);
    expect(spy.seen.map((s) => s.text)).toEqual(['second answer']); // the answer to the message
    expect((await r.rows(ran.threadId)).map((m) => m.role)).toEqual(['user', 'assistant', 'user', 'assistant', 'user', 'assistant']);
    expect(await r.hostNotes(ran.threadId)).toHaveLength(1);
  });

  // The hook gets the run's abort signal: a hook that waits ends with the
  // stop, and the run ends cancelled.
  it('a stop reaches the hook', async () => {
    const r = await makeRuntime([{ text: 'done' }, { text: 'never' }]);
    let entered = false;
    let sawStop = false;
    const chat = r.runtime.createStreamTextAgent({
      name: 'chat',
      beforeFinish: ({ abortSignal }) => new Promise<string>((resolve) => {
        entered = true;
        const timer = setTimeout(() => resolve('too late'), 5_000);
        abortSignal.addEventListener('abort', () => { clearTimeout(timer); sawStop = true; resolve(''); });
      }),
    });
    const ran = await chat.run({ prompt: 'hi' });
    const working = r.handleNext();
    for (let i = 0; i < 400 && !entered; i++) await sleep(5);
    expect(entered).toBe(true);
    expect((await chat.stop(ran.threadId)).accepted).toBe(true);
    await working;
    expect(sawStop).toBe(true);
    expect(r.calls()).toBe(1);
    expect(await r.hostNotes(ran.threadId)).toHaveLength(0);
    expect(await r.state(ran.threadId)).toBe('CANCELLED');
  });
});

// A host note is stored on a user row, but the user did not write it: after a
// compaction it must not take the place of the user's latest request.
describe('host notes and compaction', () => {
  it('a summary still keeps the user turn when only a host note follows it', () => {
    const summary = {
      role: 'system',
      content: { type: 'CONTEXT_SUMMARY', text: 'earlier work', coversUpTo: 'm1', userTurn: 'build the page' },
    };
    const answer = { role: 'assistant', content: [{ type: 'text', text: 'done' }] };
    const note = { role: 'user', content: [{ type: 'host-note', text: 'mark your items done', source: 'finish-check' }] };
    const [first] = promptMessages([summary, answer, note]);
    const text = (first!.content as any[]).map((p) => p.text).join('');
    expect(first!.role).toBe('user');
    expect(text).toContain('build the page'); // the kept request is still there
  });

  it('a summary right before a host note still goes as a user turn with the kept request', () => {
    const summary = {
      role: 'system',
      content: { type: 'CONTEXT_SUMMARY', text: 'earlier work', coversUpTo: 'm1', userTurn: 'build the page' },
    };
    const note = { role: 'user', content: [{ type: 'host-note', text: 'mark your items done', source: 'finish-check' }] };
    const [first] = promptMessages([summary, note]);
    expect(first!.role).toBe('user');
    expect((first!.content as any[]).map((p) => p.text).join('')).toContain('build the page');
  });
});
