import { SESSION_REPORT } from './messages.js';
import type { RunInput } from '../ports/runtime.js';
import { randomUUID } from 'node:crypto';
import { tool } from 'ai';
import { z } from 'zod';
import type { RuntimePorts, StopResult } from '../ports/runtime.js';
import type { AgentRunState } from './state.js';
import type { AgentLookup, RegisteredAgent } from './agent.js';
import { publish } from './publish.js';
import { HITL_PARKED, SESSION_PARK, parkForInput, respond, loadOpenHitls, isApprovalPark, ToolParkedError, type PendingHitl } from './hitl.js';
import { toolRunOf, type ToolRun } from './builtin/run.js';
import { stop } from './stop.js';
import { cancelSteer, steer } from './steer.js';
import { run } from './run.js';

// A session is an agent run on its own thread, started by a tool of the main
// agent. Its thread is a sub-thread of the main thread: the link is kept in
// the session thread's record (SESSION_LINK) and the main thread's record
// (SESSION_STARTED, SESSION_COMPLETED, SESSION_FAILED). The Go runtime has
// the same behaviour (core/session.go).
//
// A session is independent: the main thread never waits on it. A tool that
// throws parkOnSession gets a placeholder at once and its run goes on. When
// the session is done with the first task it was started for, the kit sends
// the main thread one report, as a chat message: queued into its run, or
// starting one. After that the session reports only when its model calls
// reportToMain (when asked, or when something the main thread must know
// changed). A session that ended and gets a new message carries on as the
// same session.
//
// A session is billed to the main run, the way a nested subagent is: its
// usage rows are written on the main thread, under the main run, with the
// session's run id as their agent id.

/** Marks a park that waits on a session. */
export const REASON_SESSION = 'session';

export type SessionState = 'completed' | 'failed' | 'cancelled' | 'timed_out';

export interface SessionRequest {
  /** Shown in the UI, in the run record and to the main agent. */
  name?: string;
  /** The session's first user message. */
  instructions: string;
  /** A model registry key. Absent uses the main run's model, as resolved. */
  model?: string;
  /** A registered agent's name. Absent uses the main run's agent. */
  agent?: string;
  /** When set, keeps only these of the agent's tools, by name. */
  tools?: string[];
}

export interface SessionHandle {
  threadId: string;
  runId: string;
  name: string;
  toolCallId: string;
  depth: number;
}

export interface SessionResult {
  threadId: string;
  runId: string;
  state: SessionState;
  /** The session's last answer, capped at `subagentResultCapChars`. */
  text?: string;
  error?: string;
}

export interface ParkOnSessionOptions {
  /** Kept for older callers: every session park is detached now. */
  detachable?: boolean;
  /** Kept for older callers: nothing waits on a session now. */
  ttlMs?: number;
  /** The result the model sees for the call. Absent, a note that the session
   *  is working and will report. */
  placeholder?: unknown;
}

/** What a tool throws after it starts a session:
 *
 *  throw parkOnSession(h);
 *
 *  It never blocks the main thread: the call gets a placeholder at once and
 *  the run goes on. The session shows as open on the main thread until it
 *  reports (its first task done), as a chat message.
 *
 *  @experimental Sessions may change in any release. */
export function parkOnSession(h: SessionHandle, opts: ParkOnSessionOptions = {}): ToolParkedError {
  const placeholder = opts.placeholder ?? {
    status: 'running', session: h.name, threadId: h.threadId,
    note: 'This session works on its own. It will report to this thread when it is done with its task. Do not start it again.',
  };
  return parkForInput({ reason: REASON_SESSION, payload: h, detachable: true, placeholder });
}

/** A parkOnSession, as the call gives it back: thrown (no approval wrapper
 *  around the tool), or turned into a box by the wrapper. */
function sessionParkOf(v: unknown): { h: SessionHandle; placeholder: unknown } | null {
  if (v instanceof ToolParkedError) {
    if (v.request.reason !== REASON_SESSION) return null;
    const h = v.request.payload as SessionHandle | undefined;
    return h?.runId ? { h, placeholder: v.request.placeholder } : null;
  }
  if (typeof v === 'object' && v !== null && SESSION_PARK in v) {
    const box = v as { [SESSION_PARK]: SessionHandle; placeholder: unknown };
    return box[SESSION_PARK]?.runId ? { h: box[SESSION_PARK], placeholder: box.placeholder } : null;
  }
  return null;
}

/** Kept for older callers. A session never resumes the tool that started it
 *  now, so this is undefined, unless the call was answered some other way
 *  with a session result. */
export function sessionResultOf(opts: unknown): SessionResult | undefined {
  const payload = (opts as { approval?: { payload?: unknown } } | undefined)?.approval?.payload as
    | Partial<SessionResult>
    | undefined;
  if (!payload || typeof payload !== 'object' || !payload.state || !payload.runId) return undefined;
  return payload as SessionResult;
}

/** The session thread's link to the thread that started it. */
export interface SessionLink {
  parentThreadId: string;
  parentRunId: string;
  parentAgent: string;
  toolCallId: string;
  name: string;
  agent: string;
  runId: string;
  depth: number;
  tools?: string[];
  /** Where the session's spend is booked: the main thread and a run. The
   *  first run books on the main run that started it; a carried-on run
   *  books on itself, so it settles when it ends. */
  billingThreadId: string;
  billingRunId: string;
  /** What its first run ran with, so a carried-on run runs the same way.
   *  Absent on links written before these were kept. */
  model?: string;
  tokenBudget?: number;
  costBudgetMicros?: number;
  providerOptions?: Record<string, unknown>;
}

const sessionThreadKey = (threadId: string) => `agent:session-thread:${threadId}`;
const sessionCallKey = (toolCallId: string) => `agent:session-call:${toolCallId}`;
const sessionDoneKey = (runId: string) => `agent:session-done:${runId}`;
const sessionResultKey = (toolCallId: string) => `agent:session-result:${toolCallId}`;
/** Set on a session stopped because its main thread or run stopped: it is
 *  not carried on again. A session the user stopped by itself can be. */
const sessionClosedKey = (threadId: string) => `agent:session-closed:${threadId}`;
const sessionUnparkedKey = (toolCallId: string) => `agent:session-unparked:${toolCallId}`;
/** How long the session keys live: far past any wait. */
const SESSION_KEY_TTL_SECONDS = 7 * 24 * 3600;

const warn = (deps: RuntimePorts, msg: string, meta: Record<string, unknown>) =>
  ((deps.log ?? console) as { warn?: (m: string, ...r: unknown[]) => void }).warn?.(msg, meta);

/** A thread's link to its main thread; null when it is not a session. */
export async function loadSessionLink(deps: RuntimePorts, threadId: string): Promise<SessionLink | null> {
  const e = await deps.storage.events.latest(threadId, 'SESSION_LINK');
  const link = e?.payload as SessionLink | undefined;
  return link?.parentThreadId ? link : null;
}

/** The main thread a thread belongs to: the thread itself, or, for a
 *  session's sub-thread, the top thread its chain of sessions started from.
 *  Check access to a session thread against this thread's owner. Read from
 *  the stored link, so it holds even when the KV marker is gone. */
export async function mainThreadOf(deps: RuntimePorts, threadId: string): Promise<string> {
  let id = threadId;
  // Sessions nest only sessionMaxDepth deep; the bound guards a bad link.
  for (let i = 0; i < 16; i++) {
    const link = await loadSessionLink(deps, id);
    if (!link) return id;
    id = link.parentThreadId;
  }
  throw new Error(`agentenkit: session links of thread ${threadId} do not end`);
}

/** Whether a thread is a session's sub-thread. */
export async function isSessionThread(deps: RuntimePorts, threadId: string): Promise<boolean> {
  return (await deps.kv.get(sessionThreadKey(threadId))) !== null;
}

/** What a run's tools need to start and control sessions. One per segment. */
export interface SessionHost {
  agent: RegisteredAgent;
  /** The run the calls belong to (`ToolRun.runId`). */
  runId: string;
  /** The run's model key, as resolved. */
  model: string;
  tokenBudget?: number;
  costBudgetMicros?: number;
  providerOptions?: Record<string, any>;
  /** This run's own link when it is a session. */
  link: SessionLink | null;
  /** Serialises the cap check of calls that start sessions side by side. */
  lock: Promise<unknown>;
  /** Whether the run had sessions when the segment began. */
  hadSessions?: boolean;
  /** Set once a call of this segment starts a session, so the prompt note
   *  shows it from the next step. */
  started?: boolean;
}

export function hostLookup(host: SessionHost | undefined): AgentLookup {
  return (name) => {
    if (!host) return null;
    if (!name || name === host.agent.name) return host.agent;
    return host.agent.lookup?.(name) ?? null;
  };
}

export function agentLookup(agent: RegisteredAgent | null | undefined): AgentLookup | undefined {
  if (!agent) return undefined;
  return (name) => (name === agent.name ? agent : agent.lookup?.(name) ?? null);
}

/** A box a tool call carries, so the kit knows whether the call started a
 *  session and whether it parked on it. */
export const SESSION_CALL = Symbol.for('agentenkit.sessionCall');
interface SessionCall {
  started?: SessionHandle;
}

/** Runs one tool call with a session box, and marks a call that started a
 *  session and did not park on it, so the session reports to the main thread
 *  with a message when it ends. */
export async function withSessionCall(
  run: ToolRun,
  opts: object,
  call: (opts: object) => Promise<unknown>,
): Promise<unknown> {
  const box: SessionCall = {};
  let result: unknown;
  try {
    result = await call({ ...opts, [SESSION_CALL]: box });
  } catch (err) {
    // A park on a session never blocks: the call gets its placeholder now,
    // and the session reports with a message when it is done.
    const park = sessionParkOf(err);
    if (park) {
      await markUnparked(run, park.h);
      return park.placeholder;
    }
    if (!(err instanceof ToolParkedError) && box.started) await markUnparked(run, box.started);
    throw err;
  }
  const sessionPark = sessionParkOf(result);
  if (sessionPark) {
    await markUnparked(run, sessionPark.h);
    return sessionPark.placeholder;
  }
  const parked = typeof result === 'object' && result !== null && HITL_PARKED in (result as object);
  if (box.started && !parked) await markUnparked(run, box.started);
  return result;
}

async function markUnparked(run: ToolRun, h: SessionHandle): Promise<void> {
  const deps = run.deps;
  try {
    await deps.kv.set(sessionUnparkedKey(h.toolCallId), '1', { exSeconds: SESSION_KEY_TTL_SECONDS });
    const raw = await deps.kv.get(sessionResultKey(h.toolCallId));
    if (!raw) return;
    const link = await loadSessionLink(deps, h.threadId);
    if (link) await reportSession(deps, link, JSON.parse(raw) as SessionResult, hostLookup(run.sessions));
  } catch (err) {
    warn(deps, 'session not marked as unparked; its report may not reach the main thread', { toolCallId: h.toolCallId, err });
  }
}

/** Start a session: a run of an agent on a new sub-thread of this run's
 *  thread. Only the main agent's tools can start one, and only inside a tool
 *  call. One tool call starts at most one session: a second call with the
 *  same tool call id gives back the first.
 *
 *  @experimental Sessions may change in any release. */
export async function startSession(opts: unknown, req: SessionRequest): Promise<SessionHandle> {
  const t = toolRunOf(opts);
  const host = t?.sessions;
  if (!t || !host) throw new Error('agentenkit: startSession needs a tool call inside a run');
  if (t.agentId) throw new Error("agentenkit: only the main agent's tools can start a session, not a subagent's");
  const toolCallId = (opts as { toolCallId?: string }).toolCallId;
  if (!toolCallId) throw new Error('agentenkit: startSession needs a tool call id');
  if (!req.instructions?.trim()) throw new Error('agentenkit: a session needs instructions');
  const deps = t.deps;

  const existing = await existingSession(deps, toolCallId);
  if (existing) {
    markSessionCall(opts, existing);
    return existing;
  }
  const depth = (host.link?.depth ?? 0) + 1;
  if (depth > deps.config.sessionMaxDepth) {
    throw new Error(`agentenkit: max session depth (${deps.config.sessionMaxDepth}) reached`);
  }
  const target = hostLookup(host)(req.agent ?? '');
  if (!target) throw new Error(`agentenkit: no agent registered as ${JSON.stringify(req.agent)}`);
  const model = req.model || host.model;
  const name = req.name || target.name;

  // The cap is counted under the host's lock, so calls of one step that start
  // sessions side by side see each other.
  const prior = host.lock;
  let unlock!: () => void;
  host.lock = new Promise<void>((r) => (unlock = r));
  await prior.catch(() => undefined);
  try {
    // Counted over the thread: sessions outlive the run that started them.
    const running = (await listSessions(deps, t.threadId)).filter((s) => s.state === 'running').length;
    if (running >= deps.config.sessionMaxConcurrent) {
      throw new Error(`agentenkit: this thread already has ${running} sessions going (sessionMaxConcurrent)`);
    }
    // Claimed before anything is made, so two deliveries of one call cannot
    // both start one.
    const claimed = await deps.kv.set(sessionCallKey(toolCallId), 'starting', { exSeconds: 60, onlyIfNotExists: true });
    if (!claimed) {
      const h = await existingSession(deps, toolCallId);
      if (h) {
        markSessionCall(opts, h);
        return h;
      }
      throw new Error('agentenkit: a session for this tool call is starting already');
    }
    const release = () => deps.kv.delIfValue(sessionCallKey(toolCallId), 'starting').catch(() => false);
    try {
      const thread = await deps.storage.threads.create({ model });
      const runId = randomUUID();
      const link: SessionLink = {
        parentThreadId: t.threadId, parentRunId: host.runId, parentAgent: host.agent.name,
        toolCallId, name, agent: target.name, runId, depth,
        ...(req.tools ? { tools: req.tools } : {}),
        billingThreadId: host.link?.billingThreadId ?? t.threadId,
        billingRunId: host.link?.billingRunId ?? host.runId,
        model,
        ...(host.tokenBudget ? { tokenBudget: host.tokenBudget } : {}),
        ...(host.costBudgetMicros ? { costBudgetMicros: host.costBudgetMicros } : {}),
        ...(host.providerOptions ? { providerOptions: host.providerOptions } : {}),
      };
      // The marker hides the thread from listThreads; the link is the truth.
      await deps.kv.set(sessionThreadKey(thread.id), t.threadId);
      await publish(deps, thread.id, 'SESSION_LINK', link);
      // Started is written before the run is queued, so a session that ends
      // at once never has its end before its start.
      await publish(deps, t.threadId, 'SESSION_STARTED', {
        toolCallId, threadId: thread.id, runId, name, agent: target.name, depth, parentRunId: host.runId,
      }, host.runId);
      let res;
      try {
        res = await run(deps, target, {
        threadId: thread.id, prompt: req.instructions, model, runId,
        ...(t.state ? { state: t.state } : {}),
        ...(host.tokenBudget ? { tokenBudget: host.tokenBudget } : {}),
        ...(host.costBudgetMicros ? { costBudgetMicros: host.costBudgetMicros } : {}),
        ...(host.providerOptions ? { providerOptions: host.providerOptions } : {}),
      }, { parentRunId: host.runId, depth });
        if (!res.accepted) throw new Error(`agentenkit: session not started: ${res.error}`);
      } catch (err) {
        // It never ran: the main thread hears it failed, and no hidden thread
        // is left behind.
        await deps.kv.set(sessionDoneKey(runId), 'FAILED', { exSeconds: SESSION_KEY_TTL_SECONDS }).catch(() => false);
        await publish(deps, t.threadId, 'SESSION_FAILED', {
          toolCallId, threadId: thread.id, runId, name, parentRunId: host.runId,
          state: 'failed', error: err instanceof Error ? err.message : String(err),
        }, host.runId).catch(() => undefined);
        await deps.storage.threads.delete(thread.id).catch(() => undefined);
        await deps.kv.del(sessionThreadKey(thread.id)).catch(() => undefined);
        throw err;
      }
      const h: SessionHandle = { threadId: thread.id, runId, name, toolCallId, depth };
      await deps.kv.set(sessionCallKey(toolCallId), JSON.stringify(h), { exSeconds: SESSION_KEY_TTL_SECONDS }).catch((err) => {
        warn(deps, 'session handle not kept; a retried call may start a second one', { toolCallId, err });
      });
      host.started = true;
      markSessionCall(opts, h);
      return h;
    } catch (err) {
      await release();
      throw err;
    }
  } finally {
    unlock();
  }
}

function markSessionCall(opts: unknown, h: SessionHandle) {
  const box = (opts as { [SESSION_CALL]?: SessionCall } | undefined)?.[SESSION_CALL];
  if (box) box.started = h;
}

async function existingSession(deps: RuntimePorts, toolCallId: string): Promise<SessionHandle | null> {
  const raw = await deps.kv.get(sessionCallKey(toolCallId));
  if (!raw || raw === 'starting') return null;
  try {
    const h = JSON.parse(raw) as SessionHandle;
    return h.runId ? h : null;
  } catch {
    return null;
  }
}

/** One session of a run, as the main agent and the app see it. */
export interface SessionInfo {
  name: string;
  threadId: string;
  runId: string;
  toolCallId: string;
  agent?: string;
  /** "running", "waiting" (on an approval), or how it ended. */
  state: string;
  error?: string;
  /** The session's open approvals, while it waits on them. */
  approvals?: Array<{ toolCallId: string; toolName: string; arguments?: unknown }>;
}

/** The sessions a run started on a thread, oldest first. Absent runId lists
 *  every run's. */
export async function listSessions(deps: RuntimePorts, threadId: string, runId?: string): Promise<SessionInfo[]> {
  const events = await deps.storage.events.list(threadId, {
    types: ['SESSION_STARTED', 'SESSION_RESUMED', 'SESSION_COMPLETED', 'SESSION_FAILED'],
  });
  const out: SessionInfo[] = [];
  // Keyed by the session's thread: a resumed session keeps its thread and
  // gets a new run id.
  const index = new Map<string, number>();
  for (const e of events) {
    const p = (e.payload ?? {}) as Record<string, any>;
    if (!p.runId || !p.threadId) continue;
    if (e.type === 'SESSION_STARTED') {
      if (runId && p.parentRunId !== runId) continue;
      index.set(p.threadId, out.length);
      out.push({
        name: p.name, threadId: p.threadId, runId: p.runId, toolCallId: p.toolCallId,
        ...(p.agent ? { agent: p.agent } : {}), state: 'running',
      });
      continue;
    }
    const i = index.get(p.threadId);
    if (i === undefined) continue;
    const s = out[i]!;
    if (e.type === 'SESSION_RESUMED') {
      s.runId = p.runId;
      s.state = 'running';
      delete s.error;
      continue;
    }
    // Only the end of the session's latest run counts.
    if (p.runId !== s.runId) continue;
    s.state = p.state;
    if (p.error) s.error = p.error;
  }
  return out;
}

/** `listSessions` with each running session's open approvals filled in. */
export async function listAllSessions(deps: RuntimePorts, threadId: string, runId?: string): Promise<SessionInfo[]> {
  return withLiveState(deps, await listSessions(deps, threadId, runId));
}

async function withLiveState(deps: RuntimePorts, list: SessionInfo[]): Promise<SessionInfo[]> {
  for (const s of list) {
    if (s.state !== 'running') continue;
    const thread = await deps.storage.threads.get(s.threadId).catch(() => null);
    if (thread?.state !== 'WAITING_FOR_INPUT') continue;
    const open = await loadOpenHitls(deps, s.threadId).catch(() => [] as PendingHitl[]);
    const approvals = open
      .filter((p) => isApprovalPark(p) && !p.landed)
      .map((p) => ({ toolCallId: p.toolCallId, toolName: p.toolName, arguments: p.arguments }));
    if (approvals.length > 0) {
      s.approvals = approvals;
      s.state = 'waiting';
    }
  }
  return list;
}

function sessionStateOf(state: string): SessionState {
  if (state === 'COMPLETED') return 'completed';
  if (state === 'CANCELLED') return 'cancelled';
  return 'failed';
}

/** Runs once when a session's run ends, however it ended: it tells the main
 *  thread, and answers the tool call that waits on it. Safe to call more than
 *  once; the first call does the work. */
export async function finishSession(
  deps: RuntimePorts,
  threadId: string,
  runId: string | undefined,
  state: string,
  error: string | undefined,
  lookup?: AgentLookup,
): Promise<void> {
  try {
    const link = await loadSessionLink(deps, threadId);
    if (!link || (runId && link.runId !== runId)) return;
    const won = await deps.kv.set(sessionDoneKey(link.runId), state, { exSeconds: SESSION_KEY_TTL_SECONDS, onlyIfNotExists: true });
    if (!won) return;
    const res: SessionResult = {
      threadId, runId: link.runId, state: sessionStateOf(state), ...(error ? { error } : {}),
    };
    if (res.state === 'completed') {
      res.text = (await lastAnswer(deps, threadId)).slice(0, deps.config.subagentResultCapChars);
    }
    await publish(deps, link.parentThreadId, res.state === 'completed' ? 'SESSION_COMPLETED' : 'SESSION_FAILED', {
      toolCallId: link.toolCallId, threadId, runId: link.runId, name: link.name,
      parentRunId: link.parentRunId, state: res.state, error: res.error ?? '',
    }, link.parentRunId).catch((err) => warn(deps, 'session end not published on the main thread', { err }));
    // Only the first task reports by itself. A session that carried on after
    // it reports with reportToMain, when asked.
    const first = await existingSession(deps, link.toolCallId);
    if (first && first.runId !== link.runId) return;
    await deliverSession(deps, link, res, lookup);
  } catch (err) {
    warn(deps, 'session end not handled', { threadId, err });
  }
}

/** Hand a session's result to the main thread: to the call parked on it, or,
 *  when that call did not park, as a report message. The result is kept first,
 *  so a park written just after still finds it. */
async function deliverSession(deps: RuntimePorts, link: SessionLink, res: SessionResult, lookup?: AgentLookup) {
  await deps.kv.set(sessionResultKey(link.toolCallId), JSON.stringify(res), { exSeconds: SESSION_KEY_TTL_SECONDS });
  const answer = await respond(deps, {
    threadId: link.parentThreadId, toolCallId: link.toolCallId, approved: true, payload: res,
  });
  if (answer.delivered) return;
  if ((await deps.kv.get(sessionUnparkedKey(link.toolCallId))) !== null) {
    await reportSession(deps, link, res, lookup);
  }
}

/** Runs once a park on a session is written. A session that ended before the
 *  park was written left its result; the park is answered with it now. */
export async function sessionParked(deps: RuntimePorts, threadId: string, toolCallId: string): Promise<void> {
  try {
    const raw = await deps.kv.get(sessionResultKey(toolCallId));
    if (!raw) return;
    await respond(deps, { threadId, toolCallId, approved: true, payload: JSON.parse(raw) });
  } catch (err) {
    warn(deps, 'early session result not delivered', { threadId, toolCallId, err });
  }
}

/** Tell the main thread a session ended, as a message: queued for its running
 *  run, or a new run when it has none. */
async function reportSession(deps: RuntimePorts, link: SessionLink, res: SessionResult, lookup?: AgentLookup) {
  // Always sent, even to a main thread the user stopped: the report wakes
  // it like any idle thread.
  const won = await deps.kv.set(`${sessionDoneKey(link.runId)}:report`, '1', {
    exSeconds: SESSION_KEY_TTL_SECONDS, onlyIfNotExists: true,
  });
  if (!won) return;
  const agent = lookup?.(link.parentAgent);
  if (!agent) {
    warn(deps, "session report not sent: the main thread's agent is not registered here", { session: link.runId });
    return;
  }
  let text = `[session report] Session ${JSON.stringify(link.name)} (run ${res.runId}) ended: ${res.state}.`;
  if (res.error) text += `\nError: ${res.error}`;
  if (res.text) text += `\nResult:\n${res.text}`;
  const r = await run(deps, agent, {
    threadId: link.parentThreadId, prompt: text, ifActive: 'queue',
    [SESSION_REPORT]: { type: 'session-report', session: link.name, status: res.state, text },
  } as RunInput);
  if (!r.accepted) warn(deps, 'session report not sent', { session: link.runId, err: r.error });
}

async function lastAnswer(deps: RuntimePorts, threadId: string): Promise<string> {
  const msgs = await deps.storage.messages.list(threadId, { agentId: null });
  for (let i = msgs.length - 1; i >= 0; i--) {
    const m = msgs[i]!;
    if (m.role !== 'assistant') continue;
    const content = m.content;
    let text = '';
    if (typeof content === 'string') text = content;
    else if (Array.isArray(content)) {
      for (const p of content as Array<{ type?: string; text?: string }>) if (p?.type === 'text') text += p.text ?? '';
    }
    if (text) return text;
  }
  return '';
}

/** Stop one session's run. Its end then reaches the main thread like any
 *  other end. */
export function stopSessionThread(deps: RuntimePorts, threadId: string, lookup?: AgentLookup): Promise<StopResult> {
  return stop(deps, threadId, lookup ? { agent: lookup } : {});
}

/** Stop every session a run started that is still going. Absent runId
 *  stops every session of the thread. */
export async function stopChildSessions(deps: RuntimePorts, threadId: string, runId: string | undefined, lookup?: AgentLookup) {
  let list: SessionInfo[];
  try {
    list = await listSessions(deps, threadId, runId);
  } catch (err) {
    warn(deps, 'sessions of a stopped run not read', { threadId, runId, err });
    return;
  }
  for (const s of list) {
    if (s.state !== 'running') continue;
    // Stopped with its main thread or run: closed for good.
    await deps.kv.set(sessionClosedKey(s.threadId), '1').catch((err) => warn(deps, 'session not marked closed', { threadId: s.threadId, err }));
    await stopSessionThread(deps, s.threadId, lookup).catch((err) => warn(deps, 'session not stopped', { threadId: s.threadId, err }));
  }
}

/** The session a park waits on, from its payload. */
export function sessionOfPark(p: Pick<PendingHitl, 'reason' | 'arguments'>): SessionHandle | null {
  if (p.reason !== REASON_SESSION) return null;
  const h = p.arguments as SessionHandle | undefined;
  return h?.threadId ? h : null;
}

/** Stop the session a park waits on, once the park's TTL ran out. Its result
 *  is "timed_out", unless it ended on its own just before. */
export function timeOutSession(deps: RuntimePorts, h: SessionHandle, lookup?: AgentLookup): Promise<SessionResult> {
  return endParkedSession(deps, h, 'timed_out', 'the session ran past its time limit and was stopped', lookup);
}

/** Stop the session a park waits on and say how it ended. The done key is
 *  taken first, so the stop does not answer the park itself. A session that
 *  ended on its own just before keeps its own result: its end holds the done
 *  key, and its result follows in a moment. */
export async function endParkedSession(
  deps: RuntimePorts, h: SessionHandle, state: SessionState, error: string, lookup?: AgentLookup,
): Promise<SessionResult> {
  const res: SessionResult = { threadId: h.threadId, runId: h.runId, state, error };
  const won = await deps.kv.set(sessionDoneKey(h.runId), 'CANCELLED', { exSeconds: SESSION_KEY_TTL_SECONDS, onlyIfNotExists: true });
  if (!won) {
    // Wait a little for its result: finishSession writes it right after it
    // takes the key.
    for (let i = 0; i < 50; i++) {
      const raw = await deps.kv.get(sessionResultKey(h.toolCallId));
      if (raw) {
        const own = JSON.parse(raw) as SessionResult;
        if (own.state) return own;
      }
      await new Promise((r) => setTimeout(r, 20));
    }
  }
  await stopSessionThread(deps, h.threadId, lookup).catch((err) => warn(deps, 'session not stopped', { err }));
  if (won) {
    const link = await loadSessionLink(deps, h.threadId);
    if (link) {
      await publish(deps, link.parentThreadId, 'SESSION_FAILED', {
        toolCallId: h.toolCallId, threadId: h.threadId, runId: h.runId, name: h.name,
        parentRunId: link.parentRunId, state: res.state, error: res.error,
      }, link.parentRunId).catch(() => undefined);
    }
  }
  return res;
}

/** Runs once a run has settled, for its sessions: a session tells its main
 *  thread how it ended, and a run that failed or was stopped stops the
 *  sessions it still has going. A run that completed leaves them: only a
 *  detached park can still wait on one then. */
export async function afterRunEnds(
  deps: RuntimePorts,
  agent: RegisteredAgent | null,
  info: { threadId: string; runId?: string; state: string; error?: string },
  hookError: unknown,
): Promise<void> {
  if (!info.runId) return;
  let state = info.state;
  let error = info.error;
  if (hookError !== undefined && state !== 'CANCELLED') {
    state = 'FAILED';
    error = hookError instanceof Error ? hookError.message : String(hookError);
  }
  const lookup = agentLookup(agent);
  // A user stop on the main thread stops every session still going on it:
  // sessions outlive the run that started them. A failed run stops its own.
  if (state === 'CANCELLED') await stopChildSessions(deps, info.threadId, undefined, lookup);
  else if (state !== 'COMPLETED') await stopChildSessions(deps, info.threadId, info.runId, lookup);
  await finishSession(deps, info.threadId, info.runId, state, error, lookup);
}

/** The short list of a run's sessions the main agent sees each step. */
/** How many ended sessions the note lists, newest first. Live ones are
 *  always listed. */
const NOTE_ENDED_MAX = 5;

export function sessionNote(all: SessionInfo[]): string {
  if (all.length === 0) return '';
  const live = (s: SessionInfo) => s.state === 'running' || s.state === 'waiting';
  const ended = all.filter((s) => !live(s));
  const shownEnded = new Set(ended.slice(-NOTE_ENDED_MAX));
  const list = all.filter((s) => live(s) || shownEnded.has(s));
  let out = 'Your sessions (sub-threads you started; the manageSessions tool, when you have it, controls them):\n';
  for (const s of list) {
    out += `- ${s.name}: run ${s.runId}, ${s.state}`;
    if (s.approvals?.length) {
      const names = s.approvals.map((a) => `${a.toolName} (${a.toolCallId})`).sort();
      out += `, waiting on approval of ${names.join(', ')}`;
    }
    out += '\n';
  }
  const hidden = all.length - list.length;
  if (hidden > 0) out += `(${hidden} older ended sessions not shown; manageSessions list has them all)\n`;
  return out;
}

/** Adds the run's session list to the end of each step's prompt, after the
 *  app's own prepareStep. */
export function withSessionNote(
  deps: RuntimePorts,
  threadId: string,
  host: SessionHost,
  inner?: (threadId: string, state: AgentRunState, messages: any[]) => any[] | Promise<any[]>,
) {
  return async (tid: string, state: AgentRunState, messages: any[]) => {
    if (inner) messages = await inner(tid, state, messages);
    // Read only once the run has sessions, so a run without any pays nothing.
    if (!host.hadSessions && !host.started) return messages;
    try {
      // Every session of the thread: sessions outlive the run that started
      // them, so a later run (one a report woke) still sees them.
      const note = sessionNote(await withLiveState(deps, await listSessions(deps, threadId)));
      return note ? [...messages, { role: 'system', content: note }] : messages;
    } catch (err) {
      warn(deps, 'session list not read for the prompt', { threadId, err });
      return messages;
    }
  };
}

/** Keeps the tools named in `names`. */
export function keepTools(tools: Record<string, any>, names: string[]): Record<string, any> {
  return Object.fromEntries(Object.entries(tools).filter(([name]) => names.includes(name)));
}

/** Lets the main agent see and control its thread's sessions: the ones any
 *  run of this thread started. It never acts on another thread's. */
export function manageSessionsTool(deps: RuntimePorts, threadId: string, host: SessionHost, state?: AgentRunState) {
  return tool({
    description:
      'See and control the sessions (sub-threads) this thread started: list them, stop one, send one a message, take back a message, answer an approval one waits on, or reopen one that ended.',
    inputSchema: z.object({
      action: z.enum(['list', 'stop', 'message', 'cancel_message', 'answer', 'resume'])
        .describe('What to do: list your sessions; stop one; send one a message; take back a message it has not read yet; answer one of its approvals; or resume one with a new message (an ended one carries on; one still going gets it as a message)'),
      runId: z.string().optional().describe("The session's run id (from list). Needed for every action but list"),
      message: z.string().optional().describe('For message and resume: the text to send'),
      interrupt: z.boolean().optional()
        .describe("For message: cut the session's current step and read the message now, instead of after the step"),
      messageId: z.string().optional().describe('For cancel_message: the id message gave back'),
      toolCallId: z.string().optional().describe("For answer: the approval's tool call id (from list)"),
      approved: z.boolean().optional().describe('For answer: true to approve, false to deny'),
    }),
    execute: async (input: {
      action: string; runId?: string; message?: string; interrupt?: boolean;
      messageId?: string; toolCallId?: string; approved?: boolean;
    }) => {
      const list = await withLiveState(deps, await listSessions(deps, threadId));
      if (input.action === 'list') return { sessions: list };
      const target = list.find((s) => s.runId === input.runId);
      if (!target) return { error: `No session of yours has run id ${input.runId}` };
      const lookup = hostLookup(host);
      const agent = lookup(target.agent ?? '');
      switch (input.action) {
        case 'stop':
          return stopSessionThread(deps, target.threadId, lookup);
        case 'message':
          if (!agent) return { error: "The session's agent is not registered here" };
          return steer(deps, agent, {
            threadId: target.threadId, prompt: input.message ?? '', mode: input.interrupt ? 'interrupt' : 'queue',
            ...(state ? { state } : {}),
          });
        case 'cancel_message':
          return cancelSteer(deps, { threadId: target.threadId, messageId: input.messageId ?? '', ...(state ? { state } : {}) });
        case 'resume': {
          if (!input.message?.trim()) return { error: 'resume needs a message' };
          // run() sees the session link and reopens an ended session; one
          // still going gets the message queued into its run.
          return run(deps, host.agent, {
            threadId: target.threadId, prompt: input.message, ifActive: 'queue', ...(state ? { state } : {}),
          });
        }
        case 'answer':
          return respond(deps, {
            threadId: target.threadId, toolCallId: input.toolCallId ?? '', approved: input.approved === true,
            ...(state ? { state } : {}),
          });
      }
      return { error: `Unknown action ${input.action}` };
    },
  } as any);
}

/** What run() needs to reopen an ended session on its thread. */
export interface SessionResume {
  agent: RegisteredAgent;
  link: SessionLink;
}

/** Called by run() for a new run on a thread that is not running. When the
 *  thread is a session's, the run carries the session on: it runs the
 *  session's own agent, stays linked to the main thread and billed to it.
 *  It does not report by itself when it ends (only the first task does).
 *  Null when the thread is not a session's. A reason is a refusal:
 *  `session_closed` or `session_limit`, with why. */
export async function prepareSessionResume(
  deps: RuntimePorts,
  agent: RegisteredAgent,
  threadId: string,
): Promise<SessionResume | { reason: 'session_closed' | 'session_limit'; error: string } | null> {
  // Most threads are not sessions: the marker is one cheap read.
  if (!(await isSessionThread(deps, threadId))) return null;
  const link = await loadSessionLink(deps, threadId);
  if (!link) return null;
  // Decided by how the session itself ended: one stopped with its main
  // thread or run is closed; any other can carry on.
  if ((await deps.kv.get(sessionClosedKey(threadId))) !== null) {
    return { reason: 'session_closed', error: 'This session was stopped with its main thread, so it can not be carried on' };
  }
  const target = agentLookup(agent)?.(link.agent) ?? null;
  if (!target) {
    return { reason: 'session_closed', error: `The session's agent ${JSON.stringify(link.agent)} is not registered here` };
  }
  // The run before this one may have ended a moment ago, before its end was
  // handled. Handle it now, so its end (and a first task's report) is not
  // lost when the link moves to the new run.
  if ((await deps.kv.get(sessionDoneKey(link.runId))) === null) {
    const thread = await deps.storage.threads.get(threadId).catch(() => null);
    await finishSession(deps, threadId, link.runId, thread?.state ?? 'COMPLETED', undefined, agentLookup(agent));
  }
  const running = (await listSessions(deps, link.parentThreadId))
    .filter((s) => s.state === 'running' && s.threadId !== threadId).length;
  if (running >= deps.config.sessionMaxConcurrent) {
    return { reason: 'session_limit', error: `The main thread already has ${running} sessions going (sessionMaxConcurrent)` };
  }
  return { agent: target, link };
}

/** Called by run() once a resumed session's run is admitted: the link now
 *  names the new run, and the main thread hears the session is back. */
export async function markSessionResumed(deps: RuntimePorts, threadId: string, resume: SessionResume, runId: string): Promise<void> {
  const prev = resume.link;
  // The new run books its own spend: the run that first started the session
  // has usually settled long ago.
  await publish(deps, threadId, 'SESSION_LINK', { ...prev, runId, billingRunId: runId });
  await publish(deps, prev.parentThreadId, 'SESSION_RESUMED', {
    toolCallId: prev.toolCallId, threadId, runId, name: prev.name,
    agent: prev.agent, parentRunId: prev.parentRunId,
  }, prev.parentRunId);
}

/** The static prompt the kit adds to an agent's system prompt when it runs
 *  as a session. */
export const SESSION_PROMPT =
  'You are a session: an independent worker started by a main thread. Work on your own. ' +
  'When you finish the task you were started for, the main thread hears about it by itself. ' +
  'Use the reportToMain tool when the user asks you to update the main thread, ' +
  'or when something the main thread must know has changed. ' +
  'reportToMain does not wait for a reply: after you send an update, carry on with your task. ' +
  'Never send the same update twice. If you cannot go on without an answer, send one question ' +
  'and end your turn: the answer comes to you as a new message.';

/** The kinds of status a session sends its main thread. */
export const SESSION_STATUSES = ['done', 'waiting', 'working', 'problem', 'question'] as const;
export type SessionStatus = (typeof SESSION_STATUSES)[number];

/** The built-in tool every session's run gets to send its main thread a
 *  status update. */
export function reportToMainTool(deps: RuntimePorts, threadId: string, link: SessionLink, lookup: AgentLookup, state?: AgentRunState) {
  return tool({
    description:
      'Send a short status update to the main thread that started you. Use it when the user asks you to update the main thread, ' +
      'or when something it must know has changed. If the main agent is busy it reads the update at its next step; if it is idle, it wakes up to read it.',
    inputSchema: z.object({
      status: z.enum(SESSION_STATUSES).optional()
        .describe('done: you finished something; waiting: you wait on an approval or input; working: progress; problem: something went wrong; question: the main thread must decide something. Default working'),
      text: z.string().describe('What to tell the main thread'),
    }),
    execute: async (input: { status?: SessionStatus; text: string }) => {
      const text = input.text?.trim();
      if (!text) return { sent: false, error: 'text is empty' };
      const status = input.status ?? 'working';
      const agent = lookup(link.parentAgent);
      if (!agent) return { sent: false, error: "The main thread's agent is not registered here" };
      await publish(deps, link.parentThreadId, 'SESSION_STATUS', {
        toolCallId: link.toolCallId, threadId, runId: link.runId, name: link.name, status, text,
        parentRunId: link.parentRunId,
      }, link.parentRunId).catch((err) => warn(deps, 'session status not published on the main thread', { err }));
      const prompt = `[session status] Session ${JSON.stringify(link.name)} (run ${link.runId}): ${status}\n${text}`;
      const r = await run(deps, agent, {
        threadId: link.parentThreadId, prompt, ifActive: 'queue', ...(state ? { state } : {}),
        [SESSION_REPORT]: { type: 'session-report', session: link.name, status, text: prompt },
      } as RunInput);
      if (!r.accepted) return { sent: false, error: r.error ?? 'not sent' };
      return { sent: true, ...(r.steered ? { queued: true } : { woke: true }) };
    },
  } as any);
}
