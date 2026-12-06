import { describe, expect, it } from 'bun:test';
import { simulateReadableStream, tool } from 'ai';
import { z } from 'zod';
import type { LanguageModelV1StreamPart } from './v1-mock.js';
import { MockLanguageModelV1 } from './v1-mock.js';
import { setupAgentCore } from '../src/runtime.js';
import { MemoryAdminStore } from '../src/admin/memory.js';
import { MemoryBus, MemoryKv, MemoryQueue, MemoryStorage } from '../src/adapters/memory.js';
import { compactContext, historyTokens } from '../src/core/context.js';
import { promptMessages } from '../src/core/messages.js';
import { bindStorage } from '../src/core/state.js';
import type { RuntimePorts } from '../src/ports/runtime.js';
import { resolveConfig } from '../src/core/types.js';

// A thread also compacts between the steps of one run, not only when a run
// starts: tool results pile up step by step, and one long run must not grow
// past the window. The same cases run in the Go package
// (compaction_midrun_test.go).

/** A 1,800-token budget, compacting past 1,440, keeping a 450-token tail. The
 *  agent calls "fetch" `toolSteps` times, then answers; each fetch returns
 *  `resultChars` characters. */
async function midRunRuntime(toolSteps: number, resultChars: number, summaryFails = false, nested = false) {
  const prompts: any[][] = [];
  let summaryCalls = 0;
  const usage = { promptTokens: 10, completionTokens: 5 };
  const model = new MockLanguageModelV1({
    provider: 'mock',
    modelId: 'mock-scripted',
    doStream: async ({ prompt }: any) => {
      prompts.push(prompt);
      // Nested: the parent spawns one child first, and finishes last.
      const i = prompts.length - (nested ? 1 : 0);
      const chunks: LanguageModelV1StreamPart[] = nested && i === 0
        ? [
            { type: 'tool-call', toolCallType: 'function', toolCallId: 's1', toolName: 'spawnSubagent', args: JSON.stringify({ name: 'researcher', instructions: CHILD_BRIEF }) },
            { type: 'finish', finishReason: 'tool-calls', usage },
          ]
        : i <= toolSteps
        ? [
            { type: 'tool-call', toolCallType: 'function', toolCallId: `c${i}`, toolName: 'fetch', args: '{}' },
            { type: 'finish', finishReason: 'tool-calls', usage },
          ]
        : [
            { type: 'text-delta', textDelta: 'done' },
            { type: 'finish', finishReason: 'stop', usage },
          ];
      return { stream: simulateReadableStream({ chunks }), rawCall: { rawPrompt: null, rawSettings: {} } };
    },
  });
  const summarizer = new MockLanguageModelV1({
    provider: 'mock',
    modelId: 'mock-summarizer',
    doGenerate: async () => {
      summaryCalls += 1;
      if (summaryFails) throw new Error('boom'); // every call fails, as a provider outage would
      return {
        text: 'summary',
        finishReason: 'stop',
        usage: { promptTokens: 100, completionTokens: 10 },
        rawCall: { rawPrompt: null, rawSettings: {} },
      };
    },
  });
  const storage = new MemoryStorage();
  const queue = new MemoryQueue();
  const warnings: string[] = [];
  const log = { error: () => {}, warn: (m: string) => warnings.push(m) };
  const config = resolveConfig({
    contextCeilingTokens: 2_000,
    contextOutputReserveTokens: 200,
    compactionModel: 'summarizer',
    promptCaching: false,
  });
  const resolveModel = (name: string) => ({
    instance: () => (name === 'summarizer' ? summarizer : model),
    contextWindow: 128_000,
  });
  const bus = new MemoryBus();
  const kv = new MemoryKv();
  const admin = new MemoryAdminStore();
  const runtime = await setupAgentCore({ storage, queue, bus, kv, admin, config, resolveModel, log });
  const ports: RuntimePorts = { storage: bindStorage(storage, { state: {} }), queue, bus, kv, admin, config, resolveModel, log };
  let n = 0;
  const tools = {
    fetch: tool({
      description: 'fetch',
      inputSchema: z.object({}),
      execute: async () => {
        n += 1;
        return `result-${n} ${'r'.repeat(resultChars)}`;
      },
    }),
  };
  const chat = runtime.createStreamTextAgent(
    nested
      ? { name: 'chat', model: 'gpt-4o', subagents: { tools } }
      : { name: 'chat', model: 'gpt-4o', tools },
  );
  const run = async (prompt: string) => {
    const ran = await chat.run({ prompt });
    await runtime.worker.handleJob(queue.items.shift()!);
    return ran;
  };
  return {
    storage, ports, prompts, warnings, run,
    summaryCalls: () => summaryCalls,
    compactions: (threadId: string) =>
      storage.events.store.get(threadId)!.filter((e) => e.type === 'CONTEXT_COMPACTED').length,
  };
}

/** A request whose exact words matter: a link and copy text. */
const USER_WORDS = 'look it all up at https://example.com/menu?id=42 and use this copy as is: Fresh Bread Daily, since 1987';
const CHILD_BRIEF = 'Find the answer and report back.';

/** Whether any text part of a prompt holds `text`. */
const promptHasText = (prompt: any[], text: string) =>
  prompt.some((m) =>
    typeof m.content === 'string'
      ? m.content.includes(text)
      : (m.content ?? []).some((p: any) => p?.type === 'text' && String(p.text).includes(text)));

/** Sizes a prompt the way compaction sizes the stored history. */
const promptTokens = (prompt: any[]) => historyTokens(prompt);

describe('compaction between steps (§2.6)', () => {
  it('a long run compacts between its steps', async () => {
    // Each fetch result is about 300 tokens: eight of them are far past the
    // line, and the run starts well under it.
    const r = await midRunRuntime(8, 1_200);
    const ran = await r.run(USER_WORDS);

    expect(r.storage.threads.store.get(ran.threadId)!.state).toBe('COMPLETED');
    expect(r.prompts.length).toBe(9); // every step ran

    // Every call stayed under the line.
    r.prompts.forEach((p) => expect(promptTokens(p)).toBeLessThanOrEqual(1_440));

    // The thread got a summary in the middle of the run, after some of the
    // run's own steps and before its answer.
    expect(r.summaryCalls()).toBeGreaterThan(0);
    const msgs = r.storage.messages.store.get(ran.threadId)!;
    const firstSummary = msgs.findIndex((m) => (m.content as any)?.type === 'CONTEXT_SUMMARY');
    const firstCall = msgs.findIndex((m) => m.role === 'assistant' && JSON.stringify(m.content).includes('tool-call'));
    const answer = msgs.findIndex((m) => m.role === 'assistant' && JSON.stringify(m.content).includes('done'));
    expect(firstCall).toBeGreaterThanOrEqual(0);
    expect(firstSummary).toBeGreaterThan(firstCall);
    expect(answer).toBeGreaterThan(firstSummary);

    // The first prompt after the cut opens on the summary as a user turn, then
    // the kept step's assistant turn: a list every provider takes.
    const after = r.prompts.find((p) => JSON.stringify(p).includes('Summary of the conversation so far'))!;
    expect(after[0].role).toBe('user');
    expect(after[1].role).toBe('assistant');
    // The run's own user turn went into the summary, but the summary keeps it
    // word for word, and so does every later call.
    expect(promptHasText(after, USER_WORDS)).toBe(true);
    expect(promptHasText(r.prompts.at(-1)!, USER_WORDS)).toBe(true);
    expect(promptHasText(after.slice(0, 1), "The user's latest request, word for word")).toBe(true);

    // Billed to the run, and announced.
    const rows = r.storage.usage.recorded.filter((u) => u.kind === 'compaction');
    expect(rows.length).toBe(r.summaryCalls());
    rows.forEach((u) => expect(u.runId).toBe(ran.runId));
    // Compacted in big pieces, not on every step.
    expect(r.compactions(ran.threadId)).toBeGreaterThan(0);
    expect(r.compactions(ran.threadId)).toBeLessThanOrEqual(3);
  });

  it('a step larger than the tail does not loop', async () => {
    // One fetch result alone (about 1,600 tokens) is past the line, so no
    // compaction can get the prompt under it.
    const r = await midRunRuntime(3, 6_400);
    const ran = await r.run('fetch the big one');

    expect(r.storage.threads.store.get(ran.threadId)!.state).toBe('COMPLETED');
    expect(r.prompts.length).toBe(4); // every step ran once
    // A history this size takes a few summary calls (it is cut into chunks the
    // summarizer can hold), so compactions are counted by their event.
    expect(r.summaryCalls()).toBeGreaterThan(0);
    expect(r.compactions(ran.threadId)).toBeGreaterThan(0);
    expect(r.compactions(ran.threadId)).toBeLessThanOrEqual(3);
    expect(r.warnings).toContain('prompt still past the compaction line after compacting between steps');
  });

  it('a nested run compacts its own stream between steps', async () => {
    // The parent spawns one child. The child calls "fetch" eight times, each
    // result about 300 tokens, then answers; the parent then finishes.
    const r = await midRunRuntime(8, 1_200, false, true);
    const ran = await r.run('research this');

    expect(r.storage.threads.store.get(ran.threadId)!.state).toBe('COMPLETED');
    expect(r.prompts.length).toBe(11); // every step ran
    r.prompts.forEach((p) => expect(promptTokens(p)).toBeLessThanOrEqual(1_440));

    // The summary is in the child's stream, not the parent's.
    const msgs = r.storage.messages.store.get(ran.threadId)!;
    const isSummary = (m: any) => m.content?.type === 'CONTEXT_SUMMARY';
    const childId = msgs.find((m) => m.agentId)!.agentId!;
    expect(msgs.filter((m) => m.agentId === childId && isSummary(m)).length).toBeGreaterThan(0);
    expect(msgs.filter((m) => !m.agentId && isSummary(m)).length).toBe(0);

    // The child's brief is kept word for word after the cut.
    expect(promptHasText(r.prompts.at(-2)!, CHILD_BRIEF)).toBe(true);
    // Billed to the run, and announced for the child.
    // Billed to the run, on the child's line.
    r.storage.usage.recorded.filter((u) => u.kind === 'compaction').forEach((u) => {
      expect(u.runId).toBe(ran.runId);
      expect(u.agentId).toBe(childId);
      expect(u.agentName).toBe('researcher');
    });
    const events = r.storage.events.store.get(ran.threadId)!.filter((e) => e.type === 'CONTEXT_COMPACTED');
    expect(events.length).toBeGreaterThan(0);
    expect((events[0]!.payload as any).agentId).toBe(childId);
  });

  it('the kept user turn is shown only while it is the latest', () => {
    const summary = { role: 'system', content: { type: 'CONTEXT_SUMMARY', text: 'summary', coversUpTo: 'u1', userTurn: 'translate X' } };
    const call = { role: 'assistant', content: 'working' };
    const later = { role: 'user', content: 'now summarize Y' };
    // While the run goes on, the summary turn quotes the request.
    expect(promptHasText(promptMessages([summary, call]).slice(0, 1), 'translate X')).toBe(true);
    // Once a newer request follows, the old one is not shown as the latest.
    const after = promptMessages([summary, call, later]).slice(0, 1);
    expect(promptHasText(after, 'translate X')).toBe(false);
    expect(promptHasText(after, 'word for word')).toBe(false);
  });

  it('a user turn larger than the tail is not kept word for word', async () => {
    const r = await midRunRuntime(0, 0);
    const th = await r.storage.threads.create({});
    const add = (role: string, content: unknown) => r.storage.messages.append(th.id, { role: role as any, content });
    // A pasted document past the 450-token tail: the reason a provider refuses
    // the prompt. A forced compaction must not send it again.
    await add('user', `read this ${'d'.repeat(2_400)}`);
    await add('assistant', [{ type: 'tool-call', toolCallId: 'c1', toolName: 'lookup', args: {} }]);
    await add('tool', [{ type: 'tool-result', toolCallId: 'c1', toolName: 'lookup', result: 'found' }]);
    const out = await compactContext(r.ports, th.id, 'gpt-4o', { force: true });
    expect(out[1]!.role).toBe('assistant'); // only the latest step is kept
    expect((out[0]!.content as any).userTurn).toBeUndefined();
  });

  it('a failed summary between steps does not fail the run', async () => {
    const r = await midRunRuntime(8, 1_200, true);
    const ran = await r.run('look it all up');

    expect(r.storage.threads.store.get(ran.threadId)!.state).toBe('COMPLETED');
    expect(r.prompts.length).toBe(9); // every step ran
    expect(r.summaryCalls()).toBeGreaterThan(0);
    expect(r.warnings).toContain('compaction between steps failed; going on without it');
  });
});
