import { describe, expect, it } from 'bun:test';
import { simulateReadableStream } from 'ai';
import type { LanguageModelV1StreamPart } from './v1-mock.js';
import { MockLanguageModelV1 } from './v1-mock.js';
import { setupAgentCore } from '../src/runtime.js';
import { MemoryAdminStore } from '../src/admin/memory.js';
import { MemoryBus, MemoryKv, MemoryQueue, MemoryStorage } from '../src/adapters/memory.js';
import { withViewedImages } from '../src/core/images.js';
import { resolveConfig } from '../src/core/types.js';
import { tool } from 'ai';
import { z } from 'zod';
import type { BuiltinToolOptions } from '../src/core/builtin/index.js';

// view_image. The same cases run in the Go package (view_image_test.go).

interface Step {
  text?: string;
  /** A view_image call by default; `name` and `args` script any other. */
  calls?: Array<{ id: string; url?: string; name?: string; args?: unknown }>;
}

/** The images a call was shown by view_image, empty when none. */
function viewedTurn(prompt: any[]): string[] {
  const last = prompt.at(-1);
  if (last?.role !== 'user' || !Array.isArray(last.content)) return [];
  if (!String(last.content[0]?.text ?? '').includes('view_image')) return [];
  return last.content.slice(1).map((p: any) => String(p.image ?? p.data));
}

/** A model that answers from a script, in call order, and keeps each call's
 *  prompt and the names of the tools it was offered. */
function scripted(steps: Step[]) {
  const prompts: any[][] = [];
  const tools: string[][] = [];
  const model = new MockLanguageModelV1({
    provider: 'mock',
    modelId: 'mock-view',
    doStream: async ({ prompt, mode }: any) => {
      prompts.push(prompt);
      tools.push((mode?.tools ?? []).map((t: { name: string }) => t.name));
      const s = steps[Math.min(prompts.length - 1, steps.length - 1)]!;
      const chunks: LanguageModelV1StreamPart[] = [];
      if (s.text) chunks.push({ type: 'text-delta', textDelta: s.text });
      for (const c of s.calls ?? []) {
        chunks.push({
          type: 'tool-call', toolCallType: 'function', toolCallId: c.id, toolName: c.name ?? 'view_image',
          args: JSON.stringify(c.args ?? { url: c.url }),
        });
      }
      chunks.push({
        type: 'finish', finishReason: s.calls?.length ? 'tool-calls' : 'stop',
        usage: { promptTokens: 10, completionTokens: 5 },
      });
      return { stream: simulateReadableStream({ chunks }), rawCall: { rawPrompt: null, rawSettings: {} } };
    },
  });
  return { model, prompts, tools };
}

async function runtimeFor(model: MockLanguageModelV1) {
  const storage = new MemoryStorage();
  const queue = new MemoryQueue();
  const runtime = await setupAgentCore({
    storage, bus: new MemoryBus(), queue, kv: new MemoryKv(), admin: new MemoryAdminStore(),
    resolveModel: () => ({ instance: () => model, contextWindow: 128_000 }),
    config: resolveConfig({ stopPollMs: 5, runRetryBackoffMs: 0, promptCaching: false }),
  });
  const next = async () => runtime.worker.handleJob(queue.items.shift()!);
  return { runtime, storage, next };
}

/** How many of a call's tools have this name. */
const count = (names: string[], name: string) => names.filter((n) => n === name).length;

/** Two turns: the user attaches a cat, then asks about it again. With
 *  `options`, the agent brings its own view_image built with them; without,
 *  it has no tools of its own and gets the default one. */
async function viewImageThread(second: Step[], options?: BuiltinToolOptions) {
  const { model, prompts, tools } = scripted([{ text: 'a cat' }, ...second]);
  const { runtime, storage, next } = await runtimeFor(model);
  const chat = runtime.createStreamTextAgent({
    name: 'chat', ...(options ? { tools: runtime.builtinTools(['view_image'], options) } : {}),
  });
  const first = await chat.run({ prompt: 'what is this?', attachments: [{ url: 'https://cdn.example/cat.png' }] });
  await next();
  await chat.run({ threadId: first.threadId, prompt: 'look at the cat again' });
  await next();
  const stored = storage.messages.store.get(first.threadId) ?? [];
  const toolResult = (id: string): any => {
    for (const m of stored) {
      for (const p of Array.isArray(m.content) ? (m.content as any[]) : []) {
        if (p.type === 'tool-result' && p.toolCallId === id) return p.result;
      }
    }
    return undefined;
  };
  return { prompts, tools, stored, toolResult };
}

describe('view_image', () => {
  it('every agent has view_image by default', async () => {
    const h = await viewImageThread([{ text: 'a cat again' }]);
    expect(count(h.tools[0]!, 'view_image')).toBe(1); // an agent with no tools of its own
  });

  it('a subagent has view_image by default', async () => {
    const { model, tools } = scripted([
      { calls: [{ id: 's1', name: 'spawnSubagent', args: { name: 'researcher', instructions: 'find it' } }] },
      { text: 'child: found' },
      { text: 'parent: done' },
    ]);
    const { runtime, next } = await runtimeFor(model);
    const chat = runtime.createStreamTextAgent({
      name: 'chat', model: 'gpt-4o', subagents: { profiles: { researcher: { description: 'finds facts', system: 'You research.' } } },
    });
    await chat.run({ prompt: 'go' });
    await next();
    expect(count(tools[1]!, 'view_image')).toBe(1); // the child's call, from a profile with no tools
  });

  it('a subagent uses its parent agent\'s own view_image', async () => {
    const { model, tools } = scripted([
      { calls: [{ id: 's1', name: 'spawnSubagent', args: { name: 'researcher', instructions: 'look at the mockup' } }] },
      { calls: [{ id: 'v1', url: 'https://app.example/mockup.png' }] }, // the child opens a link only the parent's allow approves
      { text: 'child: a mockup' },
      { text: 'parent: done' },
    ]);
    const { runtime, storage, next } = await runtimeFor(model);
    const chat = runtime.createStreamTextAgent({
      name: 'chat', model: 'gpt-4o',
      tools: runtime.builtinTools(['view_image'], {
        viewImage: { allow: (url) => url === 'https://app.example/mockup.png' },
      }),
      subagents: { profiles: { researcher: { description: 'finds facts', system: 'You research.' } } },
    });
    const ran = await chat.run({ prompt: 'go' });
    await next();
    expect(count(tools[1]!, 'view_image')).toBe(1);
    const results = (storage.messages.store.get(ran.threadId) ?? [])
      .flatMap((m) => (Array.isArray(m.content) ? (m.content as any[]) : []))
      .filter((p) => p.type === 'tool-result' && p.toolCallId === 'v1');
    expect(results.map((p) => p.result)).toEqual([{ ok: true, viewing: 'https://app.example/mockup.png' }]);
  });

  it('an app\'s activeTools list does not hide view_image', async () => {
    const { model, tools } = scripted([{ text: 'hi' }]);
    const { runtime, next } = await runtimeFor(model);
    const chat = runtime.createStreamTextAgent({
      name: 'chat',
      tools: { lookup: tool({ description: 'look up', inputSchema: z.object({ q: z.string() }), execute: async () => 'x' }) },
      activeTools: ['lookup'],
    } as any);
    await chat.run({ prompt: 'go' });
    await next();
    expect([...tools[0]!].sort()).toEqual(['lookup', 'view_image']);
  });

  it('an attached image is shown on the next step only', async () => {
    const h = await viewImageThread([
      { calls: [{ id: 'v1', url: 'https://cdn.example/cat.png' }] },
      { calls: [{ id: 'v2', url: 'https://evil.example/x.png' }] },
      { text: 'still a cat' },
    ]);
    expect(viewedTurn(h.prompts[2]!)).toEqual(['https://cdn.example/cat.png']); // the step after the call sees it
    expect(viewedTurn(h.prompts[3]!)).toEqual([]); // and the step after that does not
    expect(h.toolResult('v1')).toEqual({ ok: true, viewing: 'https://cdn.example/cat.png' });
    expect(String(h.toolResult('v2').error)).toContain('https://cdn.example/cat.png'); // refused, naming the attached ones
    expect(JSON.stringify(h.stored)).not.toContain('shown for this step only'); // never stored
  });

  it('images reach the model as file parts, with no deprecation warning', async () => {
    const g = globalThis as { AI_SDK_LOG_WARNINGS?: unknown };
    const before = g.AI_SDK_LOG_WARNINGS;
    const warnings: any[] = [];
    g.AI_SDK_LOG_WARNINGS = (o: { warnings: any[] }) => warnings.push(...o.warnings);
    try {
      const h = await viewImageThread([
        { calls: [{ id: 'v1', url: 'https://cdn.example/cat.png' }] },
        { text: 'still a cat' },
      ]);
      expect(viewedTurn(h.prompts[2]!)).toEqual(['https://cdn.example/cat.png']);
      expect(warnings.filter((w) => w.type === 'deprecated')).toEqual([]);
    } finally {
      g.AI_SDK_LOG_WARNINGS = before;
    }
  });

  it('allow opens a link the app vouches for', async () => {
    const h = await viewImageThread(
      [{ calls: [{ id: 'v1', url: 'https://app.example/mockup.png' }] }, { text: 'a mockup' }],
      { viewImage: { allow: (url, run) => !!run.threadId && url === 'https://app.example/mockup.png' } },
    );
    expect(viewedTurn(h.prompts[2]!)).toEqual(['https://app.example/mockup.png']);
    expect(count(h.tools[2]!, 'view_image')).toBe(1); // the agent's own one, in place of the default
  });

  it('only results after the last assistant turn count', () => {
    const result = (id: string, url: string) => ({
      role: 'tool',
      content: [{ type: 'tool-result', toolCallId: id, toolName: 'view_image', result: { ok: true, viewing: url } }],
    });
    const old: Array<{ role: string; content: unknown }> = [
      { role: 'user', content: 'hi' },
      { role: 'assistant', content: [{ type: 'tool-call', toolCallId: 'a' }] },
      result('a', 'https://cdn.example/a.png'),
      { role: 'assistant', content: [{ type: 'tool-call', toolCallId: 'b' }] },
      result('b', 'https://cdn.example/b.png'),
      result('c', 'https://cdn.example/c.png'),
    ];
    expect(viewedTurn(withViewedImages(old))).toEqual(['https://cdn.example/b.png', 'https://cdn.example/c.png']);
    const done = [...old, { role: 'assistant', content: 'ok' }];
    expect(withViewedImages(done)).toBe(done); // after the next answer, nothing is added
  });
});
