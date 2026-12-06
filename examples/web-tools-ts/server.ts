/**
 * web_search and web_fetch, and nothing else: the smallest app that shows
 * the built-in web tools. One file, nothing to stand up. SQLite on disk, a
 * queue in this process, and the shared page from ../tools-ui. One more
 * tool, render_report, is a fake slow job, to try run steering.
 *
 * The same app in Go is ../web-tools-go.
 */
import { Database } from 'bun:sqlite';
import { existsSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import { createOpenAI } from '@ai-sdk/openai';
import { jsonSchema, tool } from 'ai';
import {
  BraveWebSearch, JinaReader, JinaWebSearch, PageReader, parkForInput, pricing, setupAgentCore,
  type Search, type ToolContext,
} from 'agentenkit';
import { InlineQueue } from 'agentenkit/adapters/inline';
import { MemoryBus } from 'agentenkit/adapters/memory';
import { SqliteKv, SqliteRunStreams, SqliteStorage } from 'agentenkit/adapters/sqlite';
import { SqliteAdminStore } from 'agentenkit/admin/sqlite';

// Keys come from this folder's .env, then the repo's root .env. A key
// already in the environment wins.
loadEnv(join(import.meta.dir, '.env'));
loadEnv(join(import.meta.dir, '../../.env'));
const port = Number(process.env.PORT || 3101);
const openaiKey = process.env.OPENAI_API_KEY;
if (!openaiKey) {
  console.error('Set OPENAI_API_KEY in examples/web-tools-ts/.env (or the repo root .env).');
  process.exit(1);
}
const model = process.env.MODEL || 'gpt-4o-mini';
const openai = createOpenAI({ apiKey: openaiKey });
// The models this app prices, per million tokens.
const modelPrices = {
  'gpt-4o-mini': { inputPerMillion: 0.15, cacheReadPerMillion: 0.075, outputPerMillion: 0.6 },
  'gpt-4o': { inputPerMillion: 2.5, cacheReadPerMillion: 1.25, outputPerMillion: 10 },
};

// The web tools' adapters. Each key is passed in here, at setup; nothing
// reads it later. Brave when its key is set, else Jina. With neither, the
// agent can still read pages (our PageReader is free) but not search.
const braveKey = process.env.BRAVE_API_KEY;
const jinaKey = process.env.JINA_API_KEY;
const search: Search | undefined = braveKey
  ? new BraveWebSearch({ apiKey: braveKey })
  : jinaKey
    ? new JinaWebSearch({ apiKey: jinaKey })
    : undefined;
// Our own reader by default. WEB_READER=jina reads through Jina Reader,
// which handles pages built with JavaScript, and PDFs.
const fetcher = process.env.WEB_READER === 'jina' && jinaKey ? new JinaReader({ apiKey: jinaKey }) : new PageReader();

const db = new Database(process.env.DB_FILE || join(import.meta.dir, 'web-tools.sqlite'));
const storage = new SqliteStorage(db);
const queue = new InlineQueue();

const runtime = await setupAgentCore({
  storage,
  streams: new SqliteRunStreams(db),
  admin: SqliteAdminStore.open(db),
  bus: new MemoryBus(),
  // In the same file as the threads, so a restart forgets nothing: a
  // thread's sandbox, a run's lock, an answered approval.
  kv: new SqliteKv(db),
  queue,
  // Only the models this app prices, and MODEL. A subagent model the agent
  // names itself (gpt-3.5-turbo, say) is refused here, and the child falls
  // back to the parent's model, so no call goes out unpriced.
  resolveModel: (name) => {
    if (!(name in modelPrices) && name !== model) throw new Error(`unknown model ${name}`);
    return { instance: () => openai.chat(name), contextWindow: 128_000 };
  },
  // web_fetch with a prompt has a small model read the page; this is it.
  config: { compactionModel: 'gpt-4o-mini' },
  tools: { ...(search ? { search } : {}), fetcher },
  // Money on every usage row: the model calls, each search, and each page
  // read through Jina. Our own reader is free, so it is priced at nothing
  // rather than left unpriced.
  pricer: pricing.chain(
    pricing.table(modelPrices),
    pricing.tools({ brave: { perUse: 0.005 }, 'jina-search': { perUse: 0.0005 }, 'jina-reader': { perUse: 0.0005 }, 'page-reader': {} }),
  ),
});
queue.bind((job) => runtime.worker.handleJob(job));

// The built-in tools: one name and one input shape in every runtime, so any
// model can use them. A search result's id (s1r2) opens the page in
// web_fetch, and a prompt has a small model read the page and answer, so the
// page never fills the main context.
const webTools = runtime.builtinTools(search ? ['web_search', 'web_fetch'] : ['web_fetch'], {
  webSearch: { maxUses: 10 },
  webFetch: { maxUses: 20 },
});

// render_report: a fake slow job, to try run steering. The first call starts
// a timer in this process and parks the run on it; the worker is free at
// once. When the timer fires, we answer the park with the report, and the
// same tool call runs again with it on `approval`. The park is detachable:
// if the user sends a message while it waits, the run goes on, and the
// report comes back later as a notice. The same tool is in ../web-tools-go.
const renderReport = tool({
  description:
    'Render a report on a topic. It is a slow job that runs in the background (20 seconds unless you ' +
    'say otherwise). Start it once; its result comes back later.',
  inputSchema: jsonSchema<{ topic: string; seconds?: number }>({
    type: 'object',
    properties: {
      topic: { type: 'string', description: 'What the report is about' },
      seconds: { type: 'number', description: 'How long the job takes, 5 to 120 (default 20)' },
    },
    required: ['topic'],
    additionalProperties: false,
  }),
  execute: async ({ topic, seconds }, options) => {
    const { approval, threadId, toolCallId } = options as ToolContext;
    // Second call: the job is done, and its result is the tool's result.
    if (approval) return approval.payload;
    // First call: start the job, then park on it.
    const secs = Math.min(120, Math.max(5, Math.round(Number.isFinite(seconds) ? seconds! : 20)));
    const jobId = `job_${crypto.randomUUID().replaceAll('-', '').slice(0, 8)}`;
    setTimeout(async () => {
      try {
        const res = await runtime.hitl.respond({
          threadId, toolCallId, approved: true,
          payload: { status: 'done', report: `The report on ${topic} is done: ${topic} is covered in 3 pages.`, jobId },
        });
        console.log(`render_report ${jobId} finished: delivered=${res.delivered}${res.error ? ` (${res.error})` : ''}`);
      } catch (err) {
        console.error(`render_report ${jobId}: respond failed`, err);
      }
    }, secs * 1000);
    throw parkForInput({
      reason: 'job',
      payload: { jobId, topic, seconds: secs },
      ttlMs: (secs + 60) * 1000,
      detachable: true,
    });
  },
});

const chat = runtime.createStreamTextAgent({
  name: 'researcher',
  model,
  system:
    'You answer questions from the web. Search with web_search, then open the most useful results with ' +
    'web_fetch, passing the result id and a prompt that says what you need from the page. Cite the pages ' +
    'you used. For a question with several parts, hand each part to a subagent with spawnSubagent. ' +
    'render_report starts a slow report job. Start it once; while it runs, keep helping the user. Its ' +
    'result comes back later as a message.',
  // render_report is for the main agent only: a subagent's park cannot
  // step aside.
  tools: { ...webTools, render_report: renderReport },
  // Subagents get the web tools too, and are billed to the same run.
  // Without `model` they would run on the library's default, gpt-4o.
  subagents: { model, tools: webTools },
});

/** What the shared page shows about this app. */
const info = {
  title: 'Web tools',
  subtitle: 'web_search and web_fetch: search the web and read pages, on any model.',
  runtime: 'ts',
  tools: [...(search ? ['web_search', 'web_fetch'] : ['web_fetch']), 'render_report'],
  prompts: [
    'What is the latest version of the MCP spec? Cite the page.',
    'Summarise https://en.wikipedia.org/wiki/Ada_Lovelace in three sentences.',
    'Compare the three biggest vector databases, one subagent each.',
    'Render a report on solar power, then tell me a joke while it runs.',
  ],
  notes: [
    search ? `search: ${search.name}` : 'No BRAVE_API_KEY or JINA_API_KEY: web_fetch only, no search',
    `reader: ${fetcher.name}`,
    `model: ${model}`,
    'render_report takes 20 seconds: send a message while it runs',
  ],
};

// ---- the HTTP contract the React hook expects ----

const ui = join(import.meta.dir, '../tools-ui/dist');
if (!existsSync(join(ui, 'index.html'))) {
  console.error('Build the page first: bun run --cwd examples/tools-ui build');
  process.exit(1);
}

const json = (body: unknown, status = 200) => Response.json(body, { status });

Bun.serve({
  port,
  // This machine only: the agent spends your keys and, in the sandbox app,
  // runs commands. HOST=0.0.0.0 opens it to your network.
  hostname: process.env.HOST || '127.0.0.1',
  // The event stream stays open for as long as a tab watches the thread.
  idleTimeout: 0,
  async fetch(req) {
    try {
      return await route(req);
    } catch (err) {
      // Bad input is a 400 with a message, as in the Go apps.
      if (err instanceof BadRequest) return json({ error: err.message }, 400);
      throw err;
    }
  },
});
console.log(`${info.title} (TypeScript) on http://${process.env.HOST || '127.0.0.1'}:${port}`);

class BadRequest extends Error {}

async function route(req: Request): Promise<Response> {
  const url = new URL(req.url);
  const q = url.searchParams;
  const body = async () => {
    const b = await req.json().catch(() => null);
    if (!b || typeof b !== 'object') throw new BadRequest('the body must be a JSON object');
    return b as Record<string, any>;
  };
  const threadId = () => {
    const id = q.get('threadId');
    if (!id) throw new BadRequest('threadId is required');
    return id;
  };

  switch (`${req.method} ${url.pathname}`) {
    case 'GET /api/info':
      return json(info);
    case 'POST /api/agent/run': {
      const b = await body();
      const res = await chat.run({
        threadId: b.threadId, prompt: b.prompt, editMessageId: b.editMessageId,
        clientMessageId: b.clientMessageId,
      });
      return json(res, res.accepted ? 202 : 409);
    }
    case 'POST /api/agent/control': {
      const res = await chat.stop((await body()).threadId);
      return json(res, res.accepted ? 200 : 409);
    }
    case 'POST /api/agent/respond': {
      const res = await runtime.hitl.respond((await body()) as Parameters<typeof runtime.hitl.respond>[0]);
      return json(res, res.delivered ? 200 : 409);
    }
    // A message sent while a run is going: queued for the next step, or
    // (mode "interrupt") cutting the step that runs now.
    case 'POST /api/agent/steer': {
      const b = await body();
      const res = await chat.steer({
        threadId: b.threadId, prompt: b.prompt, attachments: b.attachments,
        mode: b.mode, clientMessageId: b.clientMessageId,
      });
      return json(res, res.accepted ? 202 : 409);
    }
    case 'POST /api/agent/steer/cancel': {
      const b = await body();
      const res = await chat.cancelSteer({ threadId: b.threadId, messageId: b.messageId });
      return json(res, res.accepted ? 200 : 409);
    }
    case 'GET /api/agent/stream': {
      const id = threadId();
      void runtime.hitl.reclaimIfOrphaned(id);
      const { stream, headers } = runtime.events.sse(id, {
        cursor: req.headers.get('last-event-id') ?? q.get('cursor') ?? q.get('since'),
        lastMessageId: q.get('lastMessageId') ?? undefined,
        signal: req.signal,
      });
      return new Response(stream, { headers });
    }
    case 'GET /api/agent/history': {
      const snap = await runtime.getThreadSnapshot(threadId());
      return snap ? json(snap) : json({ error: 'Thread not found' }, 404);
    }
    case 'GET /api/agent/usage': {
      const usage = await runtime.getThreadUsage(threadId());
      return usage ? json(usage) : json({ error: 'Thread not found' }, 404);
    }
    case 'GET /api/threads':
      return json({ threads: await threadList() });
    case 'DELETE /api/threads': {
      const res = await runtime.deleteThread(threadId());
      return json(res, res.accepted ? 200 : res.error === 'Thread not found' ? 404 : 409);
    }
  }
  if (url.pathname.startsWith('/api/')) return json({ error: 'not found' }, 404);
  // The page: a file from the build, else index.html.
  const file = Bun.file(join(ui, url.pathname === '/' ? 'index.html' : url.pathname));
  return new Response((await file.exists()) ? file : Bun.file(join(ui, 'index.html')));
}

/** The thread list, newest first, titled by each thread's first message. */
async function threadList() {
  const threads = await runtime.listThreads();
  return Promise.all(
    threads.map(async (t) => {
      const first = (await storage.messages.list(t.id)).find((m) => m.role === 'user');
      const text = typeof first?.content === 'string'
        ? first.content
        : ((first?.content as Array<{ type: string; text?: string }> | undefined)?.find((p) => p.type === 'text')?.text ?? '');
      return { ...t, title: text.slice(0, 40) };
    }),
  );
}

/** KEY=VALUE lines from a .env file, for keys not already set. */
function loadEnv(path: string) {
  if (!existsSync(path)) return;
  for (const line of readFileSync(path, 'utf8').split('\n')) {
    const m = line.trim().match(/^(?:export\s+)?([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.*)$/);
    if (!m || process.env[m[1]!] !== undefined) continue;
    process.env[m[1]!] = m[2]!.replace(/^(['"])(.*)\1$/, '$2');
  }
}
