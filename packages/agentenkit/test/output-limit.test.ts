import { describe, expect, it } from 'bun:test';
import { simulateReadableStream, tool } from 'ai';
import { z } from 'zod';
import type { LanguageModelV1StreamPart } from './v1-mock.js';
import { MockLanguageModelV1 } from './v1-mock.js';
import { setupAgentCore } from '../src/runtime.js';
import { MemoryAdminStore } from '../src/admin/memory.js';
import { MemoryBus, MemoryKv, MemoryQueue, MemoryRunStreams, MemoryStorage } from '../src/adapters/memory.js';
import { markRequiresConfirmation } from '../src/core/engine.js';
import { resolveConfig } from '../src/core/types.js';
import { HOST_NOTE_TYPE, OUTPUT_LIMIT_SOURCE } from '../src/index.js';

// A reply that hits its output limit: the run goes on in smaller parts, twice
// at most. The same cases run in the Go package (output_limit_test.go).

interface Step {
  text?: string;
  reasoning?: string;
  /** Whole calls, or one cut half way when its args are not JSON. */
  calls?: Array<{ id: string; name: string; args: string }>;
  /** A call begun and never finished. */
  open?: { id: string; name: string };
  /** A web search the provider runs itself. */
  search?: string;
  /** The call to the provider fails. */
  fails?: boolean;
  length?: boolean;
  completionTokens?: number;
}

function scriptedModel(steps: Step[]) {
  let call = 0;
  const prompts: any[][] = [];
  const next = (prompt: any[]) => {
    prompts.push(prompt);
    const s = steps[Math.min(call++, steps.length - 1)]!;
    if (s.fails) throw new Error('provider down');
    return s;
  };
  const reason = (s: Step) => (s.length ? 'length' : s.calls?.length ? 'tool-calls' : 'stop');
  const usage = (s: Step) => ({ promptTokens: 10, completionTokens: s.completionTokens ?? 5 });
  const model = new MockLanguageModelV1({
    provider: 'mock',
    modelId: 'mock-scripted',
    doGenerate: async ({ prompt }: any) => {
      const s = next(prompt);
      const calls = s.search
        ? [{ toolCallId: s.search, toolName: 'web_search', args: '{}', providerExecuted: true }]
        : s.calls?.map((c) => ({ toolCallId: c.id, toolName: c.name, args: c.args }));
      return { text: s.text, toolCalls: calls, finishReason: reason(s), usage: usage(s), rawCall: { rawPrompt: null, rawSettings: {} } } as any;
    },
    doStream: async ({ prompt }: any) => {
      const s = next(prompt);
      const chunks: LanguageModelV1StreamPart[] = [];
      if (s.reasoning) chunks.push({ type: 'reasoning', textDelta: s.reasoning } as any);
      if (s.text) chunks.push({ type: 'text-delta', textDelta: s.text });
      for (const c of s.calls ?? []) {
        chunks.push({ type: 'tool-call', toolCallType: 'function', toolCallId: c.id, toolName: c.name, args: c.args });
      }
      if (s.search) {
        chunks.push({ type: 'tool-call', toolCallType: 'function', toolCallId: s.search, toolName: 'web_search', args: '{}', providerExecuted: true });
      }
      if (s.open) {
        chunks.push({
          type: 'tool-call-delta', toolCallType: 'function', toolCallId: s.open.id, toolName: s.open.name, argsTextDelta: '{"file":"pa',
        } as any);
      }
      chunks.push({ type: 'finish', finishReason: reason(s) as any, usage: usage(s) });
      return { stream: simulateReadableStream({ chunks }), rawCall: { rawPrompt: null, rawSettings: {} } };
    },
  });
  return { model, calls: () => call, prompts };
}

async function makeRuntime(steps: Step[]) {
  const { model, calls, prompts } = scriptedModel(steps);
  const storage = new MemoryStorage();
  const bus = new MemoryBus();
  const queue = new MemoryQueue();
  const admin = new MemoryAdminStore();
  const streams = new MemoryRunStreams();
  const runtime = await setupAgentCore({
    storage, bus, queue, kv: new MemoryKv(), admin, streams,
    resolveModel: () => ({ instance: () => model, contextWindow: 128_000 }),
    config: resolveConfig({ stopPollMs: 5, runRetryBackoffMs: 0 }),
  });
  const ran: string[] = [];
  const write = tool({
    description: 'write a file', inputSchema: z.object({ file: z.string() }),
    execute: async ({ file }) => { ran.push(file); return 'ok'; },
  });
  const handleNext = async () => {
    const job = queue.items.shift();
    queue.delays.shift();
    if (!job) throw new Error('no job queued');
    await runtime.worker.handleJob(job);
  };
  const events = (threadId: string, type: string) =>
    bus.published.filter((e) => e.threadId === threadId && e.type === type).map((e) => e.payload as any);
  const lastTerminal = (threadId: string) =>
    events(threadId, 'STATE_CHANGE').filter((p) => ['COMPLETED', 'FAILED', 'CANCELLED'].includes(p.state)).at(-1);
  const rows = (threadId: string) => storage.messages.list(threadId);
  const parts = async (threadId: string) =>
    (await rows(threadId)).flatMap((m) => (Array.isArray(m.content) ? (m.content as any[]) : []));
  const notes = async (threadId: string) =>
    (await parts(threadId)).filter((p) => p.type === HOST_NOTE_TYPE && p.source === OUTPUT_LIMIT_SOURCE);
  const resultOf = async (threadId: string, id: string) =>
    (await parts(threadId)).find((p) => p.type === 'tool-result' && p.toolCallId === id)?.result;
  return { runtime, storage, streams, admin, queue, calls, prompts, ran, write, handleNext, events, lastTerminal, rows, notes, resultOf };
}

const half = '{"file":"page.css","text":"half of a lo';
const cuts: Record<string, Step> = {
  'left open': { text: 'building', length: true, open: { id: 'c1', name: 'write' } },
  'closed half': { text: 'building', length: true, calls: [{ id: 'c1', name: 'write', args: half }] },
};

describe('a reply cut off at the output limit', () => {
  for (const [name, cut] of Object.entries(cuts)) {
    it(`goes on after a call ${name}`, async () => {
      const h = await makeRuntime([cut, { calls: [{ id: 'c2', name: 'write', args: '{"file":"a.css"}' }] }, { text: 'done' }]);
      const chat = h.runtime.createStreamTextAgent({ name: 'chat', tools: { write: h.write } } as any);
      const { threadId } = await chat.run({ prompt: 'build it' });
      await h.handleNext();
      expect(h.calls()).toBe(3);
      expect(h.ran).toEqual(['a.css']);
      expect(await h.notes(threadId)).toHaveLength(1);
      expect(JSON.stringify(h.prompts[1]!.at(-1))).toContain('did not run');
      if (name === 'closed half') {
        expect(await h.resultOf(threadId, 'c1')).toContain('did not run');
        // A provider may refuse to read half-written input back.
        const sent = h.prompts[1]!.flatMap((m) => (Array.isArray(m.content) ? m.content : [])).find((p) => p.type === 'tool-call');
        expect(sent.args).toEqual({});
      }
      expect(h.lastTerminal(threadId).stopReason).toBe('completed');
    });
  }

  // Unlike the Go runtime's, the SDK runs no tool of a cut-off reply.
  it('answers a whole call before the cut one, for the model and the clients', async () => {
    const h = await makeRuntime([
      { length: true, calls: [{ id: 'c1', name: 'write', args: '{"file":"a.css"}' }], open: { id: 'c2', name: 'write' } },
      { text: 'done' },
    ]);
    const chat = h.runtime.createStreamTextAgent({ name: 'chat', tools: { write: h.write } } as any);
    const { threadId, runId } = await chat.run({ prompt: 'build it' });
    await h.handleNext();
    expect(h.ran).toEqual([]);
    expect(await h.resultOf(threadId, 'c1')).toContain('did not run');
    const items = (await h.streams.snapshot(`${runId}:1`))!.items as any[];
    expect(items.filter((i) => i.type === 'TOOL_CALL_RESULT' && i.toolCallId === 'c1')).toHaveLength(1);
    expect(h.calls()).toBe(2);
  });

  for (const [name, cut] of Object.entries({ ...cuts, text: { text: 'a long story', length: true } as Step })) {
    it(`ends the run after two more tries: ${name}`, async () => {
      const h = await makeRuntime([cut]);
      let checks = 0;
      const chat = h.runtime.createStreamTextAgent({
        name: 'chat', tools: { write: h.write }, beforeFinish: () => { checks += 1; return 'check your work'; },
      } as any);
      const { threadId, runId } = await chat.run({ prompt: 'build it' });
      await h.handleNext();
      expect(h.calls()).toBe(3);
      expect(h.ran).toEqual([]);
      expect(await h.notes(threadId)).toHaveLength(2);
      expect(checks).toBe(0);
      expect(h.lastTerminal(threadId)).toMatchObject({ state: 'COMPLETED', stopReason: 'output_limit' });
      expect((await h.admin.runs.get(runId!))!.stopReason).toBe('output_limit');
    });
  }

  it('joins text cut off half way', async () => {
    const h = await makeRuntime([{ text: 'one two ', length: true }, { text: 'three' }]);
    const chat = h.runtime.createGenerateTextAgent({ name: 'chat' } as any);
    const { runId } = await chat.run({ prompt: 'count' });
    await h.handleNext();
    expect(h.calls()).toBe(2);
    expect((await h.streams.snapshot(`${runId}:1`))!.end).toMatchObject({ text: 'one two three' });
  });

  // A retry after the cut keeps the first part, and does not mix in an answer
  // from an earlier run.
  it('joins the text after a retry', async () => {
    const h = await makeRuntime([
      { text: 'an old answer' }, { text: 'one ', length: true }, { text: 'two ', length: true }, { fails: true }, { text: 'three' },
    ]);
    const chat = h.runtime.createGenerateTextAgent({ name: 'chat', maxRetries: 0 } as any);
    const { threadId } = await chat.run({ prompt: 'hello' });
    await h.handleNext();
    const { runId } = await chat.run({ threadId, prompt: 'count' });
    while (h.queue.items.length > 0) await h.handleNext();
    expect(h.calls()).toBe(5);
    const ends = await Promise.all([1, 2].map(async (n) => (await h.streams.snapshot(`${runId}:${n}`))?.end));
    expect(ends.filter(Boolean).at(-1)).toMatchObject({ text: 'one two three' });
  });

  for (const kind of ['stream', 'one-shot']) {
    it(`leaves a search the provider ran alone: ${kind}`, async () => {
      const h = await makeRuntime([{ text: 'one two ', search: 'ws1', length: true }, { text: 'three' }]);
      const seen: string[] = [];
      const spec = { name: 'chat', tools: { write: h.write }, beforeFinish: ({ text }: any) => { seen.push(text); return ''; } } as any;
      const chat = kind === 'stream' ? h.runtime.createStreamTextAgent(spec) : h.runtime.createGenerateTextAgent(spec);
      const { threadId } = await chat.run({ prompt: 'search' });
      await h.handleNext();
      expect(h.calls()).toBe(2);
      expect(await h.resultOf(threadId, 'ws1')).toBeUndefined();
      expect(seen).toEqual(['one two three']);
    });
  }

  it('answers a call a one-shot reply was cut off in', async () => {
    const h = await makeRuntime([{ length: true, calls: [{ id: 'c1', name: 'write', args: '{}' }] }, { text: 'done' }]);
    const chat = h.runtime.createGenerateTextAgent({ name: 'chat', tools: { write: h.write } } as any);
    const { threadId } = await chat.run({ prompt: 'build it' });
    await h.handleNext();
    expect(h.ran).toEqual([]);
    expect(await h.resultOf(threadId, 'c1')).toContain('did not run');
    expect(h.calls()).toBe(2);
  });

  it('stops at the budget', async () => {
    const h = await makeRuntime([{ ...cuts['closed half']!, completionTokens: 500 }]);
    const chat = h.runtime.createStreamTextAgent({ name: 'chat', tools: { write: h.write } } as any);
    const { threadId } = await chat.run({ prompt: 'build it', tokenBudget: 100 });
    await h.handleNext();
    expect(h.calls()).toBe(1);
    expect(await h.notes(threadId)).toHaveLength(0);
    expect(h.lastTerminal(threadId).stopReason).toBe('token_budget');
  });

  it('never asks for approval of a cut call', async () => {
    const h = await makeRuntime([{ length: true, calls: [{ id: 'c1', name: 'danger', args: half }] }, { text: 'done' }]);
    const chat = h.runtime.createStreamTextAgent({ name: 'chat', tools: { danger: markRequiresConfirmation(h.write as any) } } as any);
    const { threadId } = await chat.run({ prompt: 'go' });
    await h.handleNext();
    expect(h.lastTerminal(threadId).state).toBe('COMPLETED');
    expect(h.calls()).toBe(2);
  });

  it('goes on for a helper too, in its own history', async () => {
    const h = await makeRuntime([
      { calls: [{ id: 's1', name: 'spawnSubagent', args: '{"name":"researcher","instructions":"Find it."}' }] },
      { text: 'forty ', length: true },
      { text: 'two' },
      { text: 'parent done' },
    ]);
    const chat = h.runtime.createStreamTextAgent({ name: 'chat', subagents: {} } as any);
    const { threadId } = await chat.run({ prompt: 'research this' });
    await h.handleNext();
    expect(h.calls()).toBe(4);
    expect(JSON.stringify(await h.resultOf(threadId, 's1'))).toContain('forty two');
    expect(await h.storage.messages.list(threadId, { agentId: null })).toHaveLength(4);
  });

  it('leaves nothing behind when cut while thinking', async () => {
    const h = await makeRuntime([{ reasoning: 'hmm', length: true }, { text: 'done' }]);
    const chat = h.runtime.createStreamTextAgent({ name: 'chat' } as any);
    const { threadId } = await chat.run({ prompt: 'go' });
    await h.handleNext();
    expect((await h.rows(threadId)).map((m) => m.role)).toEqual(['user', 'user', 'assistant']);
    expect(h.lastTerminal(threadId).stopReason).toBe('completed');
  });
});
