import { describe, expect, it } from 'bun:test';
import { simulateReadableStream, tool } from 'ai';
import { z } from 'zod';
import type { LanguageModelV1StreamPart } from './v1-mock.js';
import { MockLanguageModelV1 } from './v1-mock.js';
import { setupAgentCore } from '../src/runtime.js';
import { MemoryAdminStore } from '../src/admin/memory.js';
import { MemoryBus, MemoryKv, MemoryQueue, MemoryStorage } from '../src/adapters/memory.js';
import { historyTokens } from '../src/core/context.js';
import { resolveConfig } from '../src/core/types.js';

// A thread also compacts between the steps of one run, not only when a run
// starts: tool results pile up step by step, and one long run must not grow
// past the window. The same cases run in the Go package
// (compaction_midrun_test.go).

/** A 1,800-token budget, compacting past 1,440, keeping a 450-token tail. The
 *  agent calls "fetch" `toolSteps` times, then answers; each fetch returns
 *  `resultChars` characters. */
async function midRunRuntime(toolSteps: number, resultChars: number, summaryFails = false) {
  const prompts: any[][] = [];
  let summaryCalls = 0;
  const model = new MockLanguageModelV1({
    provider: 'mock',
    modelId: 'mock-scripted',
    doStream: async ({ prompt }: any) => {
      prompts.push(prompt);
      const i = prompts.length;
      const chunks: LanguageModelV1StreamPart[] = i <= toolSteps
        ? [
            { type: 'tool-call', toolCallType: 'function', toolCallId: `c${i}`, toolName: 'fetch', args: '{}' },
            { type: 'finish', finishReason: 'tool-calls', usage: { promptTokens: 10, completionTokens: 5 } },
          ]
        : [
            { type: 'text-delta', textDelta: 'done' },
            { type: 'finish', finishReason: 'stop', usage: { promptTokens: 10, completionTokens: 5 } },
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
  const runtime = await setupAgentCore({
    storage, queue, bus: new MemoryBus(), kv: new MemoryKv(), admin: new MemoryAdminStore(),
    config, resolveModel, log,
  });
  let n = 0;
  const chat = runtime.createStreamTextAgent({
    name: 'chat',
    model: 'gpt-4o',
    tools: {
      fetch: tool({
        description: 'fetch',
        inputSchema: z.object({}),
        execute: async () => {
          n += 1;
          return `result-${n} ${'r'.repeat(resultChars)}`;
        },
      }),
    },
  });
  const run = async (prompt: string) => {
    const ran = await chat.run({ prompt });
    await runtime.worker.handleJob(queue.items.shift()!);
    return ran;
  };
  return {
    storage, prompts, warnings, run,
    summaryCalls: () => summaryCalls,
    compactions: (threadId: string) =>
      storage.events.store.get(threadId)!.filter((e) => e.type === 'CONTEXT_COMPACTED').length,
  };
}

/** Sizes a prompt the way compaction sizes the stored history. */
const promptTokens = (prompt: any[]) => historyTokens(prompt);

describe('compaction between steps (§2.6)', () => {
  it('a long run compacts between its steps', async () => {
    // Each fetch result is about 300 tokens: eight of them are far past the
    // line, and the run starts well under it.
    const r = await midRunRuntime(8, 1_200);
    const ran = await r.run('look it all up');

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
    expect(JSON.stringify(after)).not.toContain('look it all up'); // the run's own turn went into the summary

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

  it('a failed summary between steps does not fail the run', async () => {
    const r = await midRunRuntime(8, 1_200, true);
    const ran = await r.run('look it all up');

    expect(r.storage.threads.store.get(ran.threadId)!.state).toBe('COMPLETED');
    expect(r.prompts.length).toBe(9); // every step ran
    expect(r.summaryCalls()).toBeGreaterThan(0);
    expect(r.warnings).toContain('compaction between steps failed; going on without it');
  });
});
