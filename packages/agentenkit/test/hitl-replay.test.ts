import { describe, expect, it } from 'bun:test';
import { simulateReadableStream, tool } from 'ai';
import { z } from 'zod';
import type { LanguageModelV1StreamPart } from './v1-mock.js';
import { MockLanguageModelV1 } from './v1-mock.js';
import { setupAgentCore } from '../src/runtime.js';
import { MemoryAdminStore } from '../src/admin/memory.js';
import { MemoryBus, MemoryKv, MemoryQueue, MemoryStorage } from '../src/adapters/memory.js';
import { markRequiresConfirmation } from '../src/core/engine.js';
import { resolveConfig } from '../src/core/types.js';
import type { RuntimeOptions, ThreadSnapshot } from '../src/ports/runtime.js';

// After a reload a client rebuilds its open parks from the snapshot's
// activeEvents. An answered park must not come back as waiting: its answer
// is a record entry of the run, so the replay closes it again.

const finish = (reason: string) =>
  ({ type: 'finish', finishReason: reason, usage: { promptTokens: 10, completionTokens: 5 } }) as LanguageModelV1StreamPart;
const call = (id: string, name: string, args: unknown) =>
  ({ type: 'tool-call', toolCallType: 'function', toolCallId: id, toolName: name, args: JSON.stringify(args) }) as LanguageModelV1StreamPart;
const say = (text: string) => ({ type: 'text-delta', textDelta: text }) as LanguageModelV1StreamPart;
const stream = (chunks: LanguageModelV1StreamPart[]) => ({
  stream: simulateReadableStream({ chunks }),
  rawCall: { rawPrompt: null, rawSettings: {} },
});
const toolResults = (prompt: any) =>
  (prompt ?? []).flatMap((m: any) => (m.role === 'tool' && Array.isArray(m.content) ? m.content : []));
const isChild = (prompt: any) =>
  (prompt ?? []).some(
    (m: any) => m.role === 'system' && String(typeof m.content === 'string' ? m.content : JSON.stringify(m.content)).includes('subagent'),
  );
const firstUserText = (prompt: any) => {
  const c = (prompt ?? []).find((m: any) => m.role === 'user')?.content;
  return typeof c === 'string' ? c : (c ?? []).map((p: any) => p?.text ?? '').join('');
};

/** The parks a client holds once it replayed the snapshot's activeEvents. */
function openParks(snap: ThreadSnapshot): string[] {
  let open: string[] = [];
  for (const e of snap.activeEvents) {
    const id = (e.payload as { toolCallId?: string } | null)?.toolCallId;
    if (e.type === 'INPUT_REQUIRED' && id) open.push(id);
    if (['HITL_RESPONSE', 'INPUT_EXPIRED', 'PARK_DETACHED'].includes(e.type)) open = open.filter((o) => o !== id);
  }
  return open;
}

async function makeRuntime(model: any, tools: Record<string, any>, nested: boolean) {
  const storage = new MemoryStorage();
  const bus = new MemoryBus();
  const queue = new MemoryQueue();
  const kv = new MemoryKv();
  const deps: RuntimeOptions = {
    storage, bus, queue, kv,
    admin: new MemoryAdminStore(),
    resolveModel: () => ({ instance: () => model, contextWindow: 128_000 }),
    config: resolveConfig({}),
  };
  const runtime = await setupAgentCore(deps);
  const chat = runtime.createStreamTextAgent({
    name: 'chat', model: 'gpt-4o', ...(nested ? { subagents: { tools } } : { tools }),
  });
  return { runtime, chat, queue, storage };
}

const sent: string[] = [];
const sendEmail = () =>
  markRequiresConfirmation(
    tool({
      inputSchema: z.object({ to: z.string() }),
      execute: async ({ to }) => { sent.push(to); return { status: 'SENT', to }; },
    }),
  );

describe('a reload during a run with several approvals', () => {
  it('replays only the park that still waits; answered ones stay closed', async () => {
    // One approval per step: c1, then c2, then c3.
    const model = new MockLanguageModelV1({
      provider: 'mock', modelId: 'mock-approvals',
      doStream: async ({ prompt }: any) => {
        const n = toolResults(prompt).length + 1;
        return stream([call(`c${n}`, 'sendEmail', { to: `${n}@x.c` }), finish('tool-calls')]);
      },
    });
    const r = await makeRuntime(model, { sendEmail: sendEmail() }, false);
    const ran = await r.chat.run({ prompt: 'go' });
    await r.runtime.worker.handleJob(r.queue.items[0]!);
    expect((await r.runtime.hitl.respond({ threadId: ran.threadId, toolCallId: 'c1', approved: true })).delivered).toBe(true);
    await r.runtime.worker.handleJob(r.queue.items.at(-1)!);
    expect((await r.runtime.hitl.respond({ threadId: ran.threadId, toolCallId: 'c2', approved: false })).delivered).toBe(true);

    // Answered, but the run has not taken the answer yet: no tool result
    // says so, only the saved answer.
    let snap = (await r.runtime.getThreadSnapshot(ran.threadId))!;
    expect(snap.thread.state).toBe('WAITING_FOR_INPUT');
    expect(openParks(snap)).toEqual([]);

    await r.runtime.worker.handleJob(r.queue.items.at(-1)!);
    snap = (await r.runtime.getThreadSnapshot(ran.threadId))!;
    expect(snap.thread.state).toBe('WAITING_FOR_INPUT');
    expect(openParks(snap)).toEqual(['c3']);
    const answers = snap.activeEvents
      .filter((e) => e.type === 'HITL_RESPONSE')
      .map((e) => ({ seq: e.seq > 0, ...(e.payload as { toolCallId: string; approved: boolean }) }));
    expect(answers).toEqual([
      { seq: true, toolCallId: 'c1', approved: true },
      { seq: true, toolCallId: 'c2', approved: false },
    ]);
  });

  it('two helper runs park in one step: answering one leaves only the other open', async () => {
    const model = new MockLanguageModelV1({
      provider: 'mock', modelId: 'mock-siblings',
      doStream: async ({ prompt }: any) => {
        if (isChild(prompt)) {
          const who = firstUserText(prompt);
          return toolResults(prompt).some((t: any) => t.toolName === 'sendEmail')
            ? stream([say(`${who} done`), finish('stop')])
            : stream([call(`${who}_call`, 'sendEmail', { to: `${who}@x.c` }), finish('tool-calls')]);
        }
        return toolResults(prompt).filter((t: any) => t.toolName === 'spawnSubagent').length === 2
          ? stream([say('both done'), finish('stop')])
          : stream([
              call('spawn_alpha', 'spawnSubagent', { name: 'alpha', instructions: 'alpha' }),
              call('spawn_beta', 'spawnSubagent', { name: 'beta', instructions: 'beta' }),
              finish('tool-calls'),
            ]);
      },
    });
    const r = await makeRuntime(model, { sendEmail: sendEmail() }, true);
    const ran = await r.chat.run({ prompt: 'send both' });
    await r.runtime.worker.handleJob(r.queue.items[0]!);
    expect(openParks((await r.runtime.getThreadSnapshot(ran.threadId))!).sort()).toEqual(['alpha_call', 'beta_call']);

    await r.runtime.hitl.respond({ threadId: ran.threadId, toolCallId: 'alpha_call', approved: true });
    await r.runtime.worker.handleJob(r.queue.items.at(-1)!);
    // The run still waits on beta, and no tool result for alpha exists yet.
    const snap = (await r.runtime.getThreadSnapshot(ran.threadId))!;
    expect(snap.thread.state).toBe('WAITING_FOR_INPUT');
    expect(openParks(snap)).toEqual(['beta_call']);
  });
});
