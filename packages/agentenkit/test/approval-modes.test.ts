import { describe, expect, it } from 'bun:test';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { simulateReadableStream, tool } from 'ai';
import { z } from 'zod';
import type { LanguageModelV1StreamPart } from './v1-mock.js';
import { MockLanguageModelV1 } from './v1-mock.js';
import { setupAgentCore } from '../src/runtime.js';
import { MemoryAdminStore } from '../src/admin/memory.js';
import { MemoryBus, MemoryKv, MemoryQueue, MemoryStorage } from '../src/adapters/memory.js';
import { LocalSandbox } from '../src/adapters/local-sandbox.js';
import { forgetSandboxHandles } from '../src/core/builtin/sandbox.js';
import { markRequiresConfirmation, markRisk } from '../src/core/engine.js';
import { askFor } from '../src/core/approval.js';
import { modeAllows, resolveConfig, type AgentConfig, type ApprovalCall, type CallRisk } from '../src/core/types.js';

// Approval modes: each call has a risk and a kind, and the thread's mode
// decides which calls wait for a person. The same cases run in the Go
// package (approval_modes_test.go).

interface Call { id: string; name: string; args?: unknown }

/** A model that makes one call per step, in order, then says "done". */
function scripted(calls: Call[]) {
  let n = 0;
  return new MockLanguageModelV1({
    provider: 'mock', modelId: 'mock',
    doStream: async () => {
      const c = calls[n++];
      const chunks: LanguageModelV1StreamPart[] = c
        ? [{ type: 'tool-call', toolCallType: 'function', toolCallId: c.id, toolName: c.name, args: JSON.stringify(c.args ?? {}) }]
        : [{ type: 'text-delta', textDelta: 'done' }];
      chunks.push({ type: 'finish', finishReason: c ? 'tool-calls' : 'stop', usage: { promptTokens: 1, completionTokens: 1 } });
      return { stream: simulateReadableStream({ chunks }), rawCall: { rawPrompt: null, rawSettings: {} } };
    },
  });
}

async function makeRuntime(model: any, config: Partial<AgentConfig> = {}, sandbox = false) {
  forgetSandboxHandles();
  const storage = new MemoryStorage();
  const queue = new MemoryQueue();
  const runtime = await setupAgentCore({
    storage, bus: new MemoryBus(), queue, kv: new MemoryKv(),
    admin: new MemoryAdminStore(),
    ...(sandbox ? { tools: { sandbox: new LocalSandbox({ rootDir: mkdtempSync(join(tmpdir(), 'modes-')) }) } } : {}),
    resolveModel: () => ({ instance: () => model, contextWindow: 128_000 }),
    config: resolveConfig({ stopPollMs: 5, promptCaching: false, ...config }),
  });
  const events = async (threadId: string, type: string) =>
    (await storage.events.listByType(threadId, type)) as Array<{ payload: any; runId?: string | null; seq: number }>;
  const state = async (threadId: string) => (await storage.threads.get(threadId))!.state;
  const next = () => runtime.worker.handleJob(queue.items.shift()!);
  return { runtime, storage, queue, events, state, next };
}

/** Three tools, one per risk that can wait: an edit, a medium call that is
 *  not an edit, and a delete (high); and a read (low). */
function modeTools(ran: string[]) {
  const runs = (name: string) =>
    tool({ inputSchema: z.object({}).passthrough(), execute: async () => { ran.push(name); return { ok: true }; } });
  return {
    edit_file: markRisk(runs('edit_file'), 'medium', 'edit'),
    send_draft: markRisk(runs('send_draft'), 'medium', 'other'),
    delete_file: markRequiresConfirmation(runs('delete_file')), // no risk set: high
    read_file: runs('read_file'), // no risk set: low
  };
}

const each = (...names: string[]): Call[] => names.map((name, i) => ({ id: `c${i + 1}`, name }));

async function modesRuntime(calls: Call[], config: Partial<AgentConfig> = {}) {
  const ran: string[] = [];
  const r = await makeRuntime(scripted(calls), config);
  const chat = r.runtime.createStreamTextAgent({ name: 'chat', model: 'gpt-4o', tools: modeTools(ran) });
  return { ...r, chat, ran };
}

describe('approval modes', () => {
  it('the table: low runs, high waits, the mode decides medium', () => {
    const low: CallRisk = { risk: 'low', kind: 'read' };
    const edit: CallRisk = { risk: 'medium', kind: 'edit' };
    const other: CallRisk = { risk: 'medium', kind: 'other' };
    const high: CallRisk = { risk: 'high', kind: 'edit' };
    const unknown = { risk: 'extreme', kind: 'other' } as unknown as CallRisk;
    const row = (mode: 'manual' | 'accept_edits' | 'auto') => [low, edit, other, high, unknown].map((r) => modeAllows(mode, r));
    expect(row('manual')).toEqual([true, false, false, false, false]);
    expect(row('accept_edits')).toEqual([true, true, false, false, false]);
    expect(row('auto')).toEqual([true, true, true, false, false]);
  });

  it('manual is the default and asks for medium', async () => {
    const r = await modesRuntime(each('read_file', 'edit_file'));
    const ran = await r.chat.run({ prompt: 'go' });
    await r.next();
    expect(r.ran).toEqual(['read_file']);
    expect(await r.state(ran.threadId)).toBe('WAITING_FOR_INPUT');
    const [req] = await r.events(ran.threadId, 'INPUT_REQUIRED');
    expect(req!.payload).toMatchObject({ toolCallId: 'c2', risk: 'medium', kind: 'edit' });
    expect(await r.runtime.hitl.mode(ran.threadId)).toBe('manual');
  });

  it('accept_edits runs edits and asks for the rest', async () => {
    const r = await modesRuntime(each('edit_file', 'send_draft'));
    const ran = await r.chat.run({ prompt: 'go', approvalMode: 'accept_edits' });
    await r.next();
    expect(r.ran).toEqual(['edit_file']);
    const [req] = await r.events(ran.threadId, 'INPUT_REQUIRED');
    expect(req!.payload.toolCallId).toBe('c2');
    const auto = await r.events(ran.threadId, 'TOOL_AUTO_APPROVED');
    expect(auto).toHaveLength(1);
    expect(auto[0]!.payload).toMatchObject({ toolCallId: 'c1', mode: 'accept_edits', by: 'mode' });
    expect(auto[0]!.runId).toBe(ran.runId!);
  });

  it('auto runs medium, but a high call still waits', async () => {
    const r = await modesRuntime(each('edit_file', 'send_draft', 'delete_file'));
    const ran = await r.chat.run({ prompt: 'go', approvalMode: 'auto' });
    await r.next();
    expect(r.ran).toEqual(['edit_file', 'send_draft']);
    const [req] = await r.events(ran.threadId, 'INPUT_REQUIRED');
    expect(req!.payload).toMatchObject({ toolCallId: 'c3', risk: 'high' });
    expect((await r.runtime.getThreadSnapshot(ran.threadId))!.approvalMode).toBe('auto');
  });

  it('a mode set during the run applies to the next call, and approves nothing waiting', async () => {
    const r = await modesRuntime(each('edit_file', 'send_draft'));
    const ran = await r.chat.run({ prompt: 'go' });
    await r.next();
    r.queue.items.shift(); // c1's expiry job
    await r.runtime.hitl.setMode({ threadId: ran.threadId, mode: 'auto' });
    expect(await r.state(ran.threadId)).toBe('WAITING_FOR_INPUT');
    expect((await r.runtime.hitl.respond({ threadId: ran.threadId, toolCallId: 'c1', approved: true })).delivered).toBe(true);
    await r.next();
    expect(r.ran).toEqual(['edit_file', 'send_draft']);
    expect(await r.state(ran.threadId)).toBe('COMPLETED');
    expect(await r.events(ran.threadId, 'APPROVAL_MODE_SET')).toHaveLength(1);
    await r.runtime.hitl.setMode({ threadId: ran.threadId, mode: 'auto' });
    expect(await r.events(ran.threadId, 'APPROVAL_MODE_SET')).toHaveLength(1);
  });

  it('an unknown mode or thread is refused', async () => {
    const r = await modesRuntime(each('read_file'));
    await expect(r.runtime.hitl.setMode({ threadId: 'nope', mode: 'auto' })).rejects.toThrow();
    const ran = await r.chat.run({ prompt: 'go' });
    await expect(r.runtime.hitl.setMode({ threadId: ran.threadId, mode: 'yolo' as any })).rejects.toThrow();
    const refused = await r.chat.run({ prompt: 'go', approvalMode: 'yolo' as any });
    expect(refused).toMatchObject({ accepted: false, threadId: '', reason: 'bad_input' });
    expect(() => resolveConfig({ approvalMode: 'yolo' as any })).toThrow();
  });

  it("the config's default is the mode of a new thread", async () => {
    const r = await modesRuntime(each('send_draft'), { approvalMode: 'auto' });
    const ran = await r.chat.run({ prompt: 'go' });
    await r.next();
    expect(r.ran).toEqual(['send_draft']);
    expect(await r.state(ran.threadId)).toBe('COMPLETED');
  });

  it('a policy decides before the mode', async () => {
    const seen: ApprovalCall[] = [];
    const r = await modesRuntime(each('delete_file', 'edit_file', 'read_file', 'send_draft'), {
      approvalPolicy: (c) => {
        seen.push(c);
        if (c.toolName === 'delete_file') return 'run'; // the app's own call, even for high
        if (c.toolName === 'send_draft' || c.toolName === 'read_file') return 'ask';
        return undefined;
      },
    });
    const ran = await r.chat.run({ prompt: 'go', approvalMode: 'auto' });
    await r.next();
    // The read never waits: the policy is not asked about low risk.
    expect(r.ran).toEqual(['delete_file', 'edit_file', 'read_file']);
    const [req] = await r.events(ran.threadId, 'INPUT_REQUIRED');
    expect(req!.payload.toolCallId).toBe('c4');
    expect(seen).toHaveLength(3);
    expect(seen[0]).toMatchObject({ risk: 'high', mode: 'auto' });
    const by = Object.fromEntries((await r.events(ran.threadId, 'TOOL_AUTO_APPROVED')).map((e) => [e.payload.toolName, e.payload.by]));
    expect(by).toEqual({ delete_file: 'policy', edit_file: 'mode' });
  });

  it('a tool with nothing to run waits, with no auto approval', async () => {
    let asked = 0;
    const r = await makeRuntime(scripted(each('pick_file')), { approvalPolicy: () => { asked++; return 'run'; } });
    // A client-side tool: the browser answers it, the server runs nothing.
    const pick_file = markRequiresConfirmation(tool({ inputSchema: z.object({}).passthrough() }));
    const chat = r.runtime.createStreamTextAgent({ name: 'chat', model: 'gpt-4o', tools: { pick_file } });
    const res = await chat.run({ prompt: 'go', approvalMode: 'auto' });
    await r.next();
    expect(await r.state(res.threadId)).toBe('WAITING_FOR_INPUT');
    expect(asked).toBe(0);
    expect(await r.events(res.threadId, 'TOOL_AUTO_APPROVED')).toHaveLength(0);
  });

  it("a policy error is the call's error", async () => {
    const r = await modesRuntime(each('send_draft'), { approvalPolicy: () => { throw new Error('policy broke'); } });
    const ran = await r.chat.run({ prompt: 'go' });
    await r.next();
    expect(r.ran).toEqual([]);
    expect(await r.state(ran.threadId)).toBe('COMPLETED');
  });

  it('one auto approval per call', async () => {
    const r = await makeRuntime(scripted(each('edit')));
    const edit = markRisk(
      tool({
        inputSchema: z.object({}).passthrough(),
        execute: async (input, opts) => {
          // The tool asks again itself, with the same risk.
          if (await askFor(opts as any, input, { risk: 'medium', kind: 'edit' })) throw new Error('asked again');
          return { ok: true };
        },
      }),
      'medium', 'edit',
    );
    const chat = r.runtime.createStreamTextAgent({ name: 'chat', model: 'gpt-4o', tools: { edit } });
    const res = await chat.run({ prompt: 'go', approvalMode: 'auto' });
    await r.next();
    expect(await r.state(res.threadId)).toBe('COMPLETED');
    expect(await r.events(res.threadId, 'TOOL_AUTO_APPROVED')).toHaveLength(1);
  });

  it('a mode of null or empty means not set, as in Go', async () => {
    const r = await modesRuntime(each('read_file'));
    expect((await r.chat.run({ prompt: 'go', approvalMode: null as any })).accepted).toBe(true);
    expect((await r.chat.run({ prompt: 'go', approvalMode: '' as any })).accepted).toBe(true);
  });

  it('riskOf decides per call', async () => {
    const ran: string[] = [];
    const r = await makeRuntime(scripted([{ id: 'c1', name: 'files', args: { op: 'view' } }, { id: 'c2', name: 'files', args: { op: 'rm' } }]));
    const files = markRisk(
      tool({ inputSchema: z.object({ op: z.string() }), execute: async ({ op }) => { ran.push(op); return { ok: true }; } }),
      (input: { op: string }) => (input.op === 'rm' ? { risk: 'high' } : { risk: 'low', kind: 'read' }),
    );
    const chat = r.runtime.createStreamTextAgent({ name: 'chat', model: 'gpt-4o', tools: { files } });
    const res = await chat.run({ prompt: 'go', approvalMode: 'auto' });
    await r.next();
    expect(ran).toEqual(['view']);
    const [req] = await r.events(res.threadId, 'INPUT_REQUIRED');
    expect(req!.payload.kind).toBe('other');
    r.queue.items.shift(); // c2's expiry job
    await r.runtime.hitl.respond({ threadId: res.threadId, toolCallId: 'c2', approved: true });
    await r.next();
    expect(ran).toEqual(['view', 'rm']);
  });

  it("a nested run follows the thread's mode", async () => {
    const executed: string[] = [];
    const isChild = (prompt: any) =>
      (prompt ?? []).some((m: any) => m.role === 'system' && JSON.stringify(m.content).includes('subagent'));
    const results = (prompt: any) => (prompt ?? []).filter((m: any) => m.role === 'tool').length;
    const model = new MockLanguageModelV1({
      provider: 'mock', modelId: 'mock',
      doStream: async ({ prompt }: any) => {
        const child = isChild(prompt);
        const done = results(prompt) > 0;
        const chunks: LanguageModelV1StreamPart[] = done
          ? [{ type: 'text-delta', textDelta: child ? 'wiped' : 'all done' }]
          : [child
              ? { type: 'tool-call', toolCallType: 'function', toolCallId: 'd1', toolName: 'wipe', args: '{"target":"prod"}' }
              : { type: 'tool-call', toolCallType: 'function', toolCallId: 's1', toolName: 'spawnSubagent', args: '{"name":"w","instructions":"wipe"}' }];
        chunks.push({ type: 'finish', finishReason: done ? 'stop' : 'tool-calls', usage: { promptTokens: 1, completionTokens: 1 } });
        return { stream: simulateReadableStream({ chunks }), rawCall: { rawPrompt: null, rawSettings: {} } };
      },
    });
    const r = await makeRuntime(model);
    const chat = r.runtime.createStreamTextAgent({
      name: 'chat', model: 'gpt-4o',
      subagents: {
        tools: {
          wipe: markRisk(tool({
            inputSchema: z.object({ target: z.string() }),
            execute: async ({ target }) => { executed.push(target); return { wiped: true }; },
          }), 'medium', 'edit'),
        },
      },
    });
    const ran = await chat.run({ prompt: 'go', approvalMode: 'auto' });
    await r.next();
    expect(executed).toEqual(['prod']);
    expect(await r.state(ran.threadId)).toBe('COMPLETED');
    const auto = await r.events(ran.threadId, 'TOOL_AUTO_APPROVED');
    expect(auto).toHaveLength(1);
    expect(auto[0]!.payload.agentId).toBeTruthy();
  });

  it('the sandbox tools follow the mode', async () => {
    const steps = [
      { id: 'e1', name: 'text_editor', args: { command: 'create', path: 'a.txt', file_text: 'x' } },
      { id: 'b1', name: 'bash', args: { command: 'cat a.txt' } },
    ];
    const r = await makeRuntime(scripted(steps), {}, true);
    const coder = r.runtime.createStreamTextAgent({ name: 'coder', tools: r.runtime.builtinTools(['bash', 'text_editor']) });
    const ran = await coder.run({ prompt: 'go', approvalMode: 'accept_edits' });
    await r.next();
    const rows = r.storage.messages.store.get(ran.threadId)!;
    const results = rows.flatMap((m) => (Array.isArray(m.content) ? (m.content as any[]) : [])).filter((p) => p.type === 'tool-result');
    expect(results.find((p) => p.toolCallId === 'e1')?.result).toEqual({ ok: true, message: 'Created a.txt.' });
    expect(await r.state(ran.threadId)).toBe('WAITING_FOR_INPUT');
    const [req] = await r.events(ran.threadId, 'INPUT_REQUIRED');
    expect(req!.payload).toMatchObject({ toolCallId: 'b1', risk: 'high' });
    const auto = await r.events(ran.threadId, 'TOOL_AUTO_APPROVED');
    expect(auto.map((e) => e.payload.kind)).toEqual(['edit']);
  });
});
