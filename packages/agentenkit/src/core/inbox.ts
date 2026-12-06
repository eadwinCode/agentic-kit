import type { RuntimePorts } from '../ports/runtime.js';
import type { AgentEvent } from './types.js';
import type { AgentRunState } from './state.js';
import type { ToolRun } from './builtin/run.js';
import { canDetach, hitlDoneKey, mainAgentPark, runApprovedTool, type PendingHitl } from './hitl.js';
import { currentRunId, inboxClaimKey, inboxKey, interruptKey, THREAD_KEY_TTL_SECONDS } from './keys.js';
import { publish } from './publish.js';
import { parkStatus } from './messages.js';

/** The run's inbox: what waits for a run that is already going. Two kinds:
 *  a steer message (a user message sent while the run is active) and a
 *  detached park's result. The items live in the thread record, so they are
 *  as durable as the record and need nothing new from any store. An item is
 *  pending until an entry says it was taken or cancelled.
 *
 *  Only the worker that holds the run lock takes items into the history. */

/** One item waiting in a run's inbox. */
export interface InboxItem {
  kind: 'message' | 'park-result';
  /** The message id, or the park's tool call id. */
  id: string;
  seq: number;
  /** The run it was sent to; for a park result, the park's run. */
  runId: string;
  /** A message's mode: "queue" or "interrupt". */
  mode: string;
  /** A message's stored user content. */
  content: unknown;
  clientMessageId: string;
  toolCallId: string;
  toolName: string;
  /** A park result's status: "finished", "denied" or "timed_out". */
  status: string;
  approved: boolean;
  payload: unknown;
  /** The park's resume agent, for a park result. */
  agentName: string;
}

const INBOX_TYPES = [
  'MESSAGE_QUEUED', 'PARK_RESULT_QUEUED', 'MESSAGE_STEERED', 'MESSAGE_UNQUEUED', 'PARK_RESULT_DELIVERED',
];

/** Every message ever queued on the thread, the items still pending (each
 *  in seq order), and the ids of the messages that were unqueued. One read
 *  of the thread record. */
export async function readInbox(
  deps: RuntimePorts,
  threadId: string,
): Promise<{ queued: InboxItem[]; pending: InboxItem[]; unqueued: Set<string> }> {
  const events = await deps.storage.events.list(threadId, { types: INBOX_TYPES });
  const done = new Set<string>();
  const unqueued = new Set<string>();
  for (const e of events) {
    const p = (e.payload ?? {}) as { messageId?: string; toolCallId?: string };
    if ((e.type === 'MESSAGE_STEERED' || e.type === 'MESSAGE_UNQUEUED') && p.messageId) done.add(`m:${p.messageId}`);
    if (e.type === 'MESSAGE_UNQUEUED' && p.messageId) unqueued.add(p.messageId);
    if (e.type === 'PARK_RESULT_DELIVERED' && p.toolCallId) done.add(`p:${p.toolCallId}`);
  }
  const queued: InboxItem[] = [];
  const pending: InboxItem[] = [];
  for (const e of events) {
    const item = itemOf(e);
    if (!item) continue;
    if (item.kind === 'message') queued.push(item);
    if (!done.has(`${item.kind === 'message' ? 'm' : 'p'}:${item.id}`)) pending.push(item);
  }
  return { queued, pending, unqueued };
}

/** Clears the interrupt key when no interrupt message waits. The key is read
 *  before the inbox, and only that value is cleared: a steer's message is
 *  saved before its key is set, so an interrupt that came after the read
 *  keeps its key. */
export async function dropInterrupt(deps: RuntimePorts, threadId: string): Promise<void> {
  const nonce = await deps.kv.get(interruptKey(threadId));
  if (nonce === null || nonce === undefined) return;
  const { pending } = await readInbox(deps, threadId);
  if (pending.some((i) => i.kind === 'message' && i.mode === 'interrupt')) return;
  await deps.kv.delIfValue(interruptKey(threadId), nonce);
}

/** The items still pending in the thread's inbox, in seq order. */
export async function loadInbox(deps: RuntimePorts, threadId: string): Promise<InboxItem[]> {
  return (await readInbox(deps, threadId)).pending;
}

function itemOf(e: AgentEvent): InboxItem | null {
  const p = (e.payload ?? {}) as Record<string, any>;
  const base = {
    seq: e.seq, runId: String(p.runId ?? ''), mode: '', content: null, clientMessageId: '',
    toolCallId: '', toolName: '', status: '', approved: false, payload: null, agentName: '',
  };
  if (e.type === 'MESSAGE_QUEUED' && p.messageId) {
    return {
      ...base, kind: 'message', id: String(p.messageId), mode: p.mode ? String(p.mode) : 'queue',
      content: p.content ?? null, clientMessageId: String(p.clientMessageId ?? ''),
    };
  }
  if (e.type === 'PARK_RESULT_QUEUED' && p.toolCallId) {
    return {
      ...base, kind: 'park-result', id: String(p.toolCallId), toolCallId: String(p.toolCallId),
      toolName: String(p.toolName ?? ''), status: parkStatus(p.status), approved: !!p.approved,
      payload: p.payload ?? null, agentName: String(p.agent ?? ''),
    };
  }
  return null;
}

/** Claim an item for `value`: "taken:<runId>" or "cancelled". The first
 *  claim wins. A run that claims an item it already claimed wins again: an
 *  earlier delivery of the same run died part way through the take.
 *
 *  A "taken:<R>" claim where R is not the thread's current run (`current`)
 *  and not the caller's own run was left by a run that died for good: the
 *  item is free again, so the stale claim is dropped and the claim tried
 *  once more. */
export async function claimItem(
  deps: RuntimePorts,
  itemId: string,
  value: string,
  current: string | undefined,
): Promise<{ won: boolean; held: string | null }> {
  const key = inboxClaimKey(itemId);
  const trySet = () => deps.kv.set(key, value, { onlyIfNotExists: true, exSeconds: THREAD_KEY_TTL_SECONDS });
  if (await trySet()) return { won: true, held: value };
  let held = await deps.kv.get(key);
  if (held === value && value.startsWith('taken:')) return { won: true, held };
  if (staleClaim(held, value, current)) {
    await deps.kv.delIfValue(key, held!);
    if (await trySet()) return { won: true, held: value };
    held = await deps.kv.get(key);
    return { won: held === value && value.startsWith('taken:'), held };
  }
  return { won: false, held };
}

/** Whether `held` is a "taken:<run>" claim of a run that died for good: not
 *  the thread's current run, and not the caller's own claim (`own`). */
export function staleClaim(held: string | null, own: string, current: string | undefined): boolean {
  if (!held?.startsWith('taken:')) return false;
  return held.slice('taken:'.length) !== (current ?? '') && held !== own;
}

/** Take back a claim this caller won when the entry that should follow it
 *  could not be saved, so a retry can claim the item again. */
async function releaseClaim(deps: RuntimePorts, itemId: string, value: string): Promise<void> {
  await deps.kv.delIfValue(inboxClaimKey(itemId), value).catch(() => false);
}

/** What a take needs to run a detached park's resume as the main agent. */
export interface TakeContext {
  runId: string;
  /** The main agent's tools, unwrapped. */
  rawTools: Record<string, any>;
  signal: AbortSignal;
  state: AgentRunState;
  toolRun: ToolRun;
}

/** A turn the take appended, in the stored shape the loop holds. */
export type TakenMessage = { role: string; content: unknown };

/** Move every pending inbox item into the main agent's history, in seq
 *  order, and return the turns it appended. Only the run lock's holder calls
 *  it. A steer message becomes a user turn; a park result becomes a user turn
 *  with one park-result part (the model reads it as a notice line).
 *
 *  It reads the hint first: no hint, nothing is read. A storage error is
 *  thrown, so the segment fails into the retry policy. A crash between an
 *  append and the entry that marks its item taken appends that item twice on
 *  the retake; that is accepted. */
export async function takeInbox(deps: RuntimePorts, threadId: string, ctx: TakeContext): Promise<TakenMessage[]> {
  const hint = await deps.kv.get(inboxKey(threadId));
  if (hint === null) return [];
  const pending = await loadInbox(deps, threadId);
  const current = await currentRunId(deps, threadId);
  const taken: TakenMessage[] = [];
  let args: Map<string, unknown> | null = null;
  for (const item of pending) {
    if (!(await claimItem(deps, item.id, `taken:${ctx.runId}`, current)).won) continue; // cancelled, or another run's
    if (item.kind === 'message') {
      const row = await deps.storage.messages.append(threadId, { role: 'user', content: item.content });
      await publish(deps, threadId, 'MESSAGE_APPENDED', {
        id: row.id, role: row.role, content: row.content, agentId: row.agentId ?? null, createdAt: row.createdAt,
        ...(item.clientMessageId ? { clientMessageId: item.clientMessageId } : {}),
      });
      await publish(deps, threadId, 'MESSAGE_STEERED', {
        messageId: item.id, runId: ctx.runId, historyMessageId: row.id,
      });
      taken.push({ role: row.role, content: row.content });
      continue;
    }
    args ??= await parkArguments(deps, threadId);
    const result = await parkResult(deps, threadId, item, args.get(item.toolCallId), ctx);
    const row = await deps.storage.messages.append(threadId, {
      role: 'user',
      content: [{
        type: 'park-result', toolCallId: item.toolCallId, toolName: item.toolName, status: item.status, result,
      }],
    });
    await publish(deps, threadId, 'MESSAGE_APPENDED', {
      id: row.id, role: row.role, content: row.content, agentId: row.agentId ?? null, createdAt: row.createdAt,
    });
    await publish(deps, threadId, 'PARK_RESULT_DELIVERED', {
      toolCallId: item.toolCallId, toolName: item.toolName, runId: ctx.runId,
      historyMessageId: row.id, status: item.status,
    });
    // The kept output is done with. The answer's key stays: it refuses a
    // second answer until it lapses.
    await deps.kv.del(hitlDoneKey(item.toolCallId));
    taken.push({ role: row.role, content: row.content });
  }
  // Every pending item was handled. An item saved after the read above set
  // a newer hint, which this leaves alone.
  await deps.kv.delIfValue(inboxKey(threadId), hint);
  return taken;
}

/** The arguments each park on the thread was raised with, by call id. */
async function parkArguments(deps: RuntimePorts, threadId: string): Promise<Map<string, unknown>> {
  const out = new Map<string, unknown>();
  for (const e of await deps.storage.events.listByType(threadId, 'INPUT_REQUIRED')) {
    const p = e.payload as { toolCallId?: string; arguments?: unknown } | null;
    if (p?.toolCallId) out.set(p.toolCallId, p.arguments);
  }
  return out;
}

/** A detached park's result as the call's result: the tool's resume when the
 *  job finished (run exactly as an approved park runs it), else a denial or
 *  a timeout. When the run that reads it has no such tool (another agent's
 *  run), the job's answer goes in as it came, so the job's output is not
 *  lost to an "Unknown tool" error. */
async function parkResult(
  deps: RuntimePorts,
  threadId: string,
  item: InboxItem,
  args: unknown,
  ctx: TakeContext,
): Promise<unknown> {
  if (item.status === 'denied') return { denied: true };
  if (item.status !== 'finished') return { timedOut: true };
  if (!ctx.rawTools[item.toolName]?.execute) return item.payload ?? null;
  return runApprovedTool(
    deps, threadId, { toolCallId: item.toolCallId, toolName: item.toolName, arguments: args },
    ctx.rawTools[item.toolName], item.payload, ctx.signal, ctx.state, ctx.toolRun,
  );
}

/** Mark every pending steer message as not delivered, with `reason`. Park
 *  results stay: they go with the next run. */
export async function unqueueMessages(deps: RuntimePorts, threadId: string, reason: string): Promise<void> {
  const current = await currentRunId(deps, threadId);
  for (const item of await loadInbox(deps, threadId)) {
    if (item.kind !== 'message') continue;
    await unqueueMessage(deps, threadId, item, reason, current);
  }
}

/** Cancel one steer message: claim it as "cancelled", then save the entry
 *  that says so. When the entry cannot be saved, the claim is taken back so
 *  a retry works. The result says who held the claim when it was lost. */
export async function unqueueMessage(
  deps: RuntimePorts,
  threadId: string,
  item: InboxItem,
  reason: string,
  current: string | undefined,
): Promise<{ won: boolean; held: string | null }> {
  const claim = await claimItem(deps, item.id, 'cancelled', current);
  if (!claim.won) return claim;
  try {
    await publish(deps, threadId, 'MESSAGE_UNQUEUED', { messageId: item.id, runId: item.runId, reason });
  } catch (err) {
    await releaseClaim(deps, item.id, 'cancelled');
    throw err;
  }
  return claim;
}

/** What a run parked on `open` should do about the messages in its inbox.
 *
 *  With no steer message waiting, nothing (`act` false: the usual rules
 *  apply). Otherwise each park still open (not answered, not expired) is
 *  detached when it can be; else skipped when a message asks to interrupt
 *  and the park is the main agent's own; else the run keeps waiting (`act` false), because a queued message waits
 *  for a park that cannot detach. `act` is true only when at least one park
 *  is detached or skipped. */
export function steerDecision(
  open: PendingHitl[],
  readiness: Array<'answered' | 'expired' | 'open'>,
  inbox: InboxItem[],
): { act: boolean; detach: PendingHitl[]; skip: PendingHitl[] } {
  const none = { act: false, detach: [], skip: [] };
  const messages = inbox.filter((i) => i.kind === 'message');
  if (messages.length === 0) return none;
  const interrupt = messages.some((m) => m.mode === 'interrupt');
  const detach: PendingHitl[] = [];
  const skip: PendingHitl[] = [];
  for (let i = 0; i < open.length; i++) {
    if (readiness[i] !== 'open') continue;
    const p = open[i]!;
    if (canDetach(p)) detach.push(p);
    else if (interrupt && mainAgentPark(p)) skip.push(p);
    else return none;
  }
  return { act: detach.length + skip.length > 0, detach, skip };
}
