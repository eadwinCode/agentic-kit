import { describe, expect, it } from 'bun:test';
import { simulateReadableStream } from 'ai';
import type { LanguageModelV1StreamPart } from './v1-mock.js';
import { MockLanguageModelV1 } from './v1-mock.js';
import { setupAgentCore } from '../src/runtime.js';
import { MemoryAdminStore } from '../src/admin/memory.js';
import { MemoryBus, MemoryKv, MemoryQueue, MemoryStorage } from '../src/adapters/memory.js';
import { historyTokens } from '../src/core/context.js';
import { contentTokens, IMAGE_TOKEN_ESTIMATE, imagePlaceholder, trimOldImages } from '../src/core/images.js';
import { userContent } from '../src/core/messages.js';
import { resolveConfig, type AgentConfig } from '../src/core/types.js';

// Images before the latest keepImageTurns user turns go as a line of text,
// and every image counts as one fixed estimate. The same cases run in the Go
// package (images_test.go).

async function twoTurnsWithImages(config: Partial<AgentConfig>) {
  const prompts: any[][] = [];
  const model = new MockLanguageModelV1({
    provider: 'mock',
    modelId: 'mock-images',
    doStream: async ({ prompt }: any) => {
      prompts.push(prompt);
      const chunks: LanguageModelV1StreamPart[] = [
        { type: 'text-delta', textDelta: 'ok' },
        { type: 'finish', finishReason: 'stop', usage: { promptTokens: 10, completionTokens: 5 } },
      ];
      return { stream: simulateReadableStream({ chunks }), rawCall: { rawPrompt: null, rawSettings: {} } };
    },
  });
  const storage = new MemoryStorage();
  const queue = new MemoryQueue();
  const runtime = await setupAgentCore({
    storage, bus: new MemoryBus(), queue, kv: new MemoryKv(), admin: new MemoryAdminStore(),
    resolveModel: () => ({ instance: () => model, contextWindow: 128_000 }),
    config: resolveConfig({ stopPollMs: 5, runRetryBackoffMs: 0, promptCaching: false, ...config }),
  });
  const next = async () => runtime.worker.handleJob(queue.items.shift()!);
  const chat = runtime.createStreamTextAgent({ name: 'chat' });
  const first = await chat.run({ prompt: 'what is this?', attachments: [{ url: 'https://cdn.example/cat.png' }] });
  await next();
  await chat.run({
    threadId: first.threadId, prompt: 'and this?', attachments: [{ url: 'https://cdn.example/dog.png' }],
  });
  await next();
  const parts = prompts[1]!.flatMap((m: any) => (Array.isArray(m.content) ? m.content : []));
  return {
    images: parts.filter((p: any) => p.type === 'image').map((p: any) => String(p.image)),
    text: parts.filter((p: any) => p.type === 'text').map((p: any) => p.text).join('\n'),
    stored: storage.messages.store.get(first.threadId)![0]!.content as any[],
  };
}

describe('images in the prompt (§2.6)', () => {
  it('keep image turns shows only the latest turns images', async () => {
    const { images, text, stored } = await twoTurnsWithImages({ keepImageTurns: 1 });
    expect(images).toEqual(['https://cdn.example/dog.png']); // only the latest turn's image goes
    expect(text).toContain(imagePlaceholder('https://cdn.example/cat.png')); // the older one is a line with its link
    expect(stored[1]).toMatchObject({ type: 'image', image: 'https://cdn.example/cat.png' }); // stored as it was
  });

  it('by default every image stays', async () => {
    const { images } = await twoTurnsWithImages({});
    expect(images).toHaveLength(2);
  });

  it('a data url is not repeated in its placeholder', () => {
    const data = `data:image/png;base64,${'A'.repeat(4_000)}`;
    const history = [
      { id: '1', role: 'user', content: userContent('old', [{ url: data }]) },
      { id: '2', role: 'assistant', content: 'ok' },
      { id: '3', role: 'user', content: 'new' },
    ];
    const trimmed = trimOldImages(history, 1);
    expect(JSON.stringify(trimmed[0]!.content)).not.toContain('base64');
    expect(JSON.stringify(history[0]!.content)).toContain('base64'); // the caller's history is not touched
    expect(trimOldImages(history, 2)).toBe(history); // the image is inside the kept turns
  });

  it('an image counts as the fixed estimate, not its length', () => {
    const data = `data:image/png;base64,${'A'.repeat(400_000)}`;
    const tokens = historyTokens([{ content: userContent('hi', [{ url: data }]) }]);
    expect(tokens).toBeGreaterThanOrEqual(IMAGE_TOKEN_ESTIMATE);
    expect(tokens).toBeLessThanOrEqual(IMAGE_TOKEN_ESTIMATE + 50);
    expect(historyTokens([{ content: userContent('hi', [{ url: 'https://cdn.example/a.png' }]) }]))
      .toBeGreaterThanOrEqual(IMAGE_TOKEN_ESTIMATE); // a short link still counts as an image
    const prompt = [{ role: 'user', content: [{ type: 'text', text: 'hi' }, { type: 'image', image: data }] }];
    expect(contentTokens(prompt)).toBeLessThanOrEqual(IMAGE_TOKEN_ESTIMATE + 50); // the prompt is counted the same way
  });

  it('a park result is not a user turn', () => {
    const history = [
      { id: '1', role: 'user', content: userContent('check this', [{ url: 'https://cdn.example/cat.png' }]) },
      { id: '2', role: 'assistant', content: 'working on it' },
      {
        id: '3', role: 'user',
        content: [{ type: 'park-result', toolCallId: 'p1', toolName: 'render', status: 'finished', result: 'done' }],
      },
    ];
    expect(trimOldImages(history, 1)).toBe(history); // the user's latest image stays while a job reports back
  });

  it('a summary keeping a data image counts it as one image', () => {
    const data = `data:image/png;base64,${'A'.repeat(400_000)}`;
    const userTurn = userContent('make it like this', [{ url: data }]);
    const tokens = historyTokens([
      { content: { type: 'CONTEXT_SUMMARY', text: 'the story so far', coversUpTo: '1', userTurn } },
    ]);
    expect(tokens).toBeGreaterThanOrEqual(IMAGE_TOKEN_ESTIMATE);
    expect(tokens).toBeLessThanOrEqual(IMAGE_TOKEN_ESTIMATE + 100);
  });

  it('a summary keeping a text turn counts as the whole row', () => {
    const content = {
      type: 'CONTEXT_SUMMARY', text: 'the story so far, with an image mentioned', coversUpTo: '1', userTurn: 'make it blue',
    };
    expect(historyTokens([{ content }])).toBe(Math.ceil(JSON.stringify(content).length / 4)); // no image, so the row's own estimate
  });

  it('a negative keep image turns is refused', () => {
    expect(() => resolveConfig({ keepImageTurns: -1 })).toThrow();
    expect(resolveConfig().keepImageTurns).toBe(0); // off by default
  });
});
