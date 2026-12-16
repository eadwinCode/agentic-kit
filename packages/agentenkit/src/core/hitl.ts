import { withSessionCall } from './session.js';
import { randomUUID } from 'node:crypto';
import type { RuntimePorts } from '../ports/runtime.js';
import type { RespondInput, RespondResult } from '../ports/runtime.js';
import type { AgentEvent, CallRisk, NestedDescriptor, ProviderOptions, ResumeInfo } from './types.js';
import type { AgentRunState } from './state.js';
import { publish, publishEvent, runStatePayload, transition } from './publish.js';
import { APPROVAL_GATE, approvalGate, riskOf, type RiskSettings } from './approval.js';
import { currentRunId, setInboxHint } from './keys.js';
import { reclaimIfOrphaned } from './reclaim.js';
import { enqueueJob } from './lease.js';
import { DuplicateJobError, PRIORITY_LOW } from '../ports/queue.js';
import { callWithSandboxHook } from './builtin/sandbox.js';
import { REASON_SESSION, sessionParked } from './session.js';
import { TOOL_RUN, toolRunOf, type ToolRun } from './builtin/run.js';

export const HITL_TTL_MS = 15 * 60_000;

/** Result value a parked `requiresConfirmation` tool returns (§2.5). The
 *  engine scans a step's tool results for this marker to end the run segment;
 *  it is never persisted as a tool result — the resumed segment appends the
 *  user's verdict (or the timeout denial) instead. */
export const HITL_PARKED = '__hitl_parked__';

export const hitlKey = (toolCallId: string) => `agent:hitl:${toolCallId}`;
/** The answer to a park the run detached: the first answer (or the timeout)
 *  to write it wins. Kept apart from hitlKey, which holds the segment's
 *  steer marker for that park. */
export const hitlDetachedKey = (toolCallId: string) => `agent:hitl-detached:${toolCallId}`;

/** What a segment writes in a park's hitlKey before it detaches or skips the
 *  park for a steer message: its claim on the park, so an answer that lands
 *  at the same time is not lost. A marker is not an answer. */
export const STEER_DETACH_MARKER = '{"steered":"detach"}';
export const STEER_SKIP_MARKER = '{"steered":"skip"}';

/** The steer action a hitlKey value names, or null when it is an answer (or
 *  nothing). */
export function steerMarker(raw: string | null): 'detach' | 'skip' | null {
  if (raw === STEER_DETACH_MARKER) return 'detach';
  if (raw === STEER_SKIP_MARKER) return 'skip';
  return null;
}
/** A park's expiry row on the queue, so an answer can withdraw it. */
export const expiryJobKey = (toolCallId: string) => `hitl-expiry:${toolCallId}`;
/** A park's resume row on the queue: one per answer, so the queue itself
 *  refuses a second resume for the same call. */
export const resumeJobKey = (toolCallId: string) => `hitl-resume:${toolCallId}`;

/** Keeps an approved tool's output until its result is saved (§2.5), so a
 *  retry lands the same output instead of running the tool again. */
export const hitlDoneKey = (toolCallId: string) => `agent:hitl-done:${toolCallId}`;

export interface HitlResponse {
  approved: boolean;
  payload?: unknown;
}

/** One tool call left waiting on an approval further down (§2.7). A park by
 *  the main agent has none; a park inside a nested run has one per level, the
 *  innermost waiter first. `agentId` names the stream the waiting call lives
 *  in — `null` for the main agent. */
export interface HitlFrame {
  agentId: string | null;
  toolCallId: string;
  /** How to re-enter the owner's loop when this frame unwinds. Absent for the
   *  main agent, whose loop the engine re-enters itself. */
  nested?: NestedDescriptor;
}

/** Marks a park raised by a `requiresConfirmation` tool: a human decides.
 *  Any other reason is a tool that parked itself (§2.5). */
export const REASON_APPROVAL = 'approval';

/** A tool's own park (§2.5). The tool has started something it must not wait
 *  for in-process (a build, a render, a long job) and asks to be resumed when
 *  it is done: the run lock and the worker are released, the request is
 *  durable, and `respond(toolCallId, payload)` runs the SAME tool call again
 *  with the payload on its `approval`. Nothing waits meanwhile. */
export interface ParkRequest {
  /** Names what the run is waiting on ("job", say). It rides the
   *  INPUT_REQUIRED event, so a UI can tell it from an approval and skip the
   *  card. Empty means REASON_APPROVAL. */
  reason?: string;
  /** Published as the request's arguments: the job id, a URL, whatever the
   *  responder needs to find the work. */
  payload?: unknown;
  /** How long the park stays answerable; absent keeps `config.hitlTtlMs`. A
   *  job that outlives it resumes as expired, like an unanswered approval. */
  ttlMs?: number;
  /** The park may be detached when the user sends a new message while the
   *  run waits on it: the call gets `placeholder` as its result for now, the
   *  run goes on, and the job's result comes back later as a notice
   *  message. Only a main-agent park that is not an approval can detach. */
  detachable?: boolean;
  /** The result the call gets when it is detached. Absent, a note that says
   *  the job is still running (see DEFAULT_PLACEHOLDER). */
  placeholder?: unknown;
  /** The call's risk and kind, for an approval: it rides the INPUT_REQUIRED
   *  event, so a UI can show how much is at stake. */
  risk?: CallRisk;
}

/** What a detached call gets as its result when the tool gave no
 *  placeholder of its own. */
export const DEFAULT_PLACEHOLDER = {
  status: 'running',
  note: 'This job is still running. Its result will arrive later as a message. Do not start it again.',
};

/** What a tool throws to park itself:
 *
 * ```ts
 * throw parkForInput({ reason: 'job', payload: { jobId }, ttlMs: 30 * 60_000 });
 * ```
 *
 *  The engine turns it into a durable park. A resumed call sees
 *  `ctx.approval` set and must return a result; a resumed call that parks
 *  again is reported to the model as a tool error. */
/** Marks a call that "parked" on a session: it never blocks, so the call
 *  gets this box back at once. The session code takes the placeholder out
 *  and marks the session to report (see session.ts). */
export const SESSION_PARK = Symbol.for('agentenkit.sessionPark');

export class ToolParkedError extends Error {
  constructor(public readonly request: ParkRequest) {
    super(`tool parked: ${request.reason ?? REASON_APPROVAL}`);
    this.name = 'ToolParkedError';
  }
}

/** A tool call cut off by a user stop (§2.1). Unlike any other tool error it
 *  is not handed to the model: a stop tears the whole run down. */
export class RunStoppedError extends Error {
  constructor(cause: unknown) {
    super(cause instanceof Error ? cause.message : String(cause));
    this.name = 'RunStoppedError';
  }
}

export function parkForInput(request: ParkRequest = {}): ToolParkedError {
  return new ToolParkedError(request);
}

export interface ParkInput {
  threadId: string;
  toolCallId: string;
  toolName: string;
  args: unknown;
  agentId?: string | null;
  /** REASON_APPROVAL, or what a self-parking tool said (§2.5). */
  reason?: string;
  /** Overrides `config.hitlTtlMs` for this park; absent keeps it. */
  ttlMs?: number;
  /** The calls waiting on this answer, innermost first (§2.7). Empty for a
   *  main-agent park, which reduces this to the plain §2.5 flow. */
  frames?: HitlFrame[];
  /** The nested run that raised this park; absent when the main agent did. */
  nested?: NestedDescriptor;
  /** Dispatch ticket persisted in the INPUT_REQUIRED payload (§2.5) */
  resume: ResumeInfo;
  /** See ParkRequest.detachable. */
  detachable?: boolean;
  /** See ParkRequest.placeholder. */
  placeholder?: unknown;
  /** See ParkRequest.risk. */
  risk?: CallRisk;
}

/** Holds the parks a segment raised until the step that raised them is saved
 *  (§2.5). A tool call parks in the middle of a model step, before the step's
 *  messages exist. Writing the park then would let the answer, a failed step
 *  or a stop act on a tool call the history does not have yet. So the wrapper
 *  only records the park here; the main loop commits the box once its step is
 *  saved, and a failed step simply drops it. Nested runs share their parent's
 *  box, so a park raised any depth down waits for the main agent's step too. */
export class ParkBox {
  private parks: ParkInput[] = [];
  add(p: ParkInput) {
    this.parks.push(p);
  }
  take(): ParkInput[] {
    const out = this.parks;
    this.parks = [];
    return out;
  }
}

/** Write every park the box holds: WAITING_FOR_INPUT, the INPUT_REQUIRED
 *  request and its expiry job (see parkForApproval). Called once the step that
 *  raised them is durable. */
export async function commitParks(deps: RuntimePorts, box: ParkBox | undefined): Promise<void> {
  if (!box) return;
  for (const p of box.take()) await parkForApproval(deps, p);
}

/** Wrap every tool so a call can park (§2.5) instead of blocking. A marked
 *  tool parks BEFORE it runs: the request is persisted as INPUT_REQUIRED and
 *  the wrapper returns the park sentinel; the real tool runs when a human
 *  answers (see resumePendingHitl), in whichever stream owns it. Any other
 *  tool may park ITSELF by throwing `parkForInput(...)` after starting work
 *  it cannot wait for; the same machinery resumes it with the responder's
 *  payload. Nothing blocks either way.
 *
 *  Shared by the main agent and every nested run (§2.7): the only difference
 *  is the `agentId` asking and the `frames` waiting on the answer. */
export function withHitl(
  deps: RuntimePorts,
  threadId: string,
  tools: Record<string, any>,
  ctx: {
    resume: ResumeInfo;
    agentId?: string | null;
    frames?: HitlFrame[];
    nested?: NestedDescriptor;
    /** Where parks wait for their step to be saved (see ParkBox). Absent
     *  parks at once. */
    parks?: ParkBox;
    /** Calls whose tool failed, by id, with the message: their live chunk
     *  names the error (see chunkPayload). */
    toolErrors?: Map<string, string>;
  },
): Record<string, any> {
  const out: Record<string, any> = {};
  for (const [name, t] of Object.entries(tools)) {
    const park = async (toolCallId: string, args: unknown, request: ParkRequest, signal?: AbortSignal) => {
      // A call whose step was already cut (a steer, a stop) parks nothing:
      // the step is dropped, and its park with it.
      if (signal?.aborted) throw signal.reason ?? new Error('the step was cut');
      const p: ParkInput = {
        threadId,
        toolCallId,
        toolName: name,
        args,
        agentId: ctx.agentId ?? null,
        frames: ctx.frames ?? [],
        ...(ctx.nested ? { nested: ctx.nested } : {}),
        resume: ctx.resume,
        ...(request.reason ? { reason: request.reason } : {}),
        ...(request.ttlMs !== undefined ? { ttlMs: request.ttlMs } : {}),
        ...(request.detachable ? { detachable: true } : {}),
        ...(request.placeholder !== undefined ? { placeholder: request.placeholder } : {}),
        ...(request.risk ? { risk: request.risk } : {}),
      };
      // Written once the step is saved; with no box, at once.
      if (ctx.parks) ctx.parks.add(p);
      else await parkForApproval(deps, p);
      return { [HITL_PARKED]: toolCallId };
    };
    const gate = approvalGate(deps, threadId, name, ctx);
    // gated asks the gate first: a call it holds back parks as an approval,
    // one it lets through runs. Every call carries the gate in its options,
    // so a tool that asks for approval itself (askFor) decides the same way.
    const gated = (run?: (args: unknown, opts: any) => Promise<unknown>) =>
      async (args: unknown, opts: { toolCallId?: string; abortSignal?: AbortSignal }) => {
        const toolCallId = opts?.toolCallId ?? randomUUID();
        let r: CallRisk;
        let ask: boolean;
        try {
          r = await riskOf(t as RiskSettings, args);
          // Nothing to run: it waits, and the gate is not asked, so no auto
          // approval is written for a call that waits.
          ask = !run || (await gate(args, r, toolCallId));
        } catch (err) {
          // An error here is the call's, like the tool's own (see below):
          // the model sees it as the call's result, as in Go.
          if (err instanceof RunStoppedError || opts?.abortSignal?.aborted) throw err;
          const message = err instanceof Error ? err.message : String(err);
          ctx.toolErrors?.set(toolCallId, message);
          return `error: ${message}`;
        }
        if (ask || !run) return park(toolCallId, args, { reason: REASON_APPROVAL, risk: r }, opts?.abortSignal);
        return run(args, { ...opts, toolCallId, [APPROVAL_GATE]: gate });
      };
    const execute = (t as any)?.execute as
      | ((args: unknown, opts: any) => Promise<unknown>)
      | undefined;
    if ((t as any)?.requiresConfirmation && !execute) {
      // Nothing to run here: it always waits.
      out[name] = { ...t, execute: gated() };
      continue;
    }
    if (!execute) {
      out[name] = t;
      continue;
    }
    out[name] = {
      ...t,
      execute: gated(async (args: unknown, opts: { toolCallId?: string; approval?: unknown }) => {
        try {
          // Around the tool's own work, so the hook sees its real error, and
          // an error from the hook is handled below like the tool's own.
          return await callWithSandboxHook(
            toolRunOf(opts),
            name,
            opts?.toolCallId,
            (e) => e instanceof ToolParkedError,
            (run) => execute(args, run ? { ...opts, [TOOL_RUN]: run } : opts),
          );
        } catch (err) {
          // A tool that fails is news for the model, not the end of the run:
          // the error goes back as the call's result, worded exactly as the
          // Go runtime words it, and the model decides what to do next.
          // Thrown instead, the SDK would fail the whole step and spend a
          // retry on what may be a plain bad input.
          if (!(err instanceof ToolParkedError)) {
            // A stop is not the tool's failure: it ends the run, as it does
            // in Go, where the cancelled step never reaches the model.
            if (err instanceof RunStoppedError || (opts as any)?.abortSignal?.aborted) throw err;
            const message = err instanceof Error ? err.message : String(err);
            if (opts?.toolCallId) ctx.toolErrors?.set(opts.toolCallId, message);
            return `error: ${message}`;
          }
          // A session is never waited on: no park, the call has its
          // placeholder now. Also on a resumed call (one that ran after its
          // approval): it does not park.
          if (err.request.reason === 'session') {
            return { [SESSION_PARK]: err.request.payload, placeholder: err.request.placeholder };
          }
          // A resumed call that parks again has nowhere to go: the verdict
          // for this call is being consumed right now.
          if (opts?.approval) {
            throw new Error(`tool ${name} parked again on resume; a resumed call must return`);
          }
          return park(opts?.toolCallId ?? randomUUID(), err.request.payload ?? null, err.request, (opts as any)?.abortSignal);
        }
      }),
    };
  }
  return out;
}

/** The §2.5 suspension as a durable state transition — NO process waits.
 *  Flips WAITING_FOR_INPUT on both homes and appends INPUT_REQUIRED to the
 *  replayable event log (with the resume ticket). The engine then ends the
 *  run segment; /api/agent/respond (or the expiry job below) resumes it via
 *  the queue.
 *
 *  The park also schedules its OWN expiry: one delayed dispatch of the same
 *  run, timed for just after the TTL. Without it the deadline only exists
 *  while somebody happens to be watching the thread — close the tab and the
 *  approval never times out at all. The delayed job holds no process; the
 *  queue holds it, exactly like the original dispatch (§2.8).
 *
 *  It carries the PARKED run's id, so the answer and the expiry are two
 *  deliveries of one run: whichever resolves the park first wins, and the
 *  run lock makes the other a no-op. */
export async function parkForApproval(deps: RuntimePorts, i: ParkInput): Promise<void> {
  const ttlMs = i.ttlMs && i.ttlMs > 0
    ? i.ttlMs
    : i.reason === REASON_SESSION ? deps.config.sessionTtlMs : deps.config.hitlTtlMs;
  const expiresAt = new Date(Date.now() + ttlMs).toISOString();
  // Only while the run still owns a going thread (§3.4). A step can park
  // several calls, so the thread may already be WAITING. A run that was
  // stopped meanwhile parks nothing: the stop has ended it, and a later prompt
  // repairs the call it left without a result.
  const parked = await transition(deps, i.threadId, {
    from: ['RUNNING', 'WAITING_FOR_INPUT'],
    to: 'WAITING_FOR_INPUT',
    runId: i.resume.runId,
    model: i.resume.model,
  });
  if (!parked) return;
  await publish(deps, i.threadId, 'INPUT_REQUIRED', {
    toolCallId: i.toolCallId,
    toolName: i.toolName,
    agentId: i.agentId ?? null,
    arguments: i.args,
    inputSchema: null,
    // The unwind chain (§2.7) — empty for a main-agent park.
    frames: i.frames ?? [],
    ...(i.nested ? { nested: i.nested } : {}),
    resume: i.resume,
    // REASON_APPROVAL, or the self-parking tool's own word, and the park's
    // own deadline (§2.5). A park recorded before these existed reads as
    // an approval on the config's TTL.
    reason: i.reason ?? REASON_APPROVAL,
    expiresAt,
    ...(i.detachable ? { detachable: true } : {}),
    ...(i.placeholder !== undefined ? { placeholder: i.placeholder } : {}),
    ...(i.risk ? { risk: i.risk.risk, kind: i.risk.kind } : {}),
  });
  // The park names its run and when the run started, like every other
  // STATE_CHANGE, so a client keeps its timer without refetching history.
  const runId = await currentRunId(deps, i.threadId);
  await publish(deps, i.threadId, 'STATE_CHANGE', await runStatePayload(deps, 'WAITING_FOR_INPUT', runId));

  // Best-effort, and deliberately last. The park is ALREADY durable by this
  // point — state flipped on both homes, INPUT_REQUIRED on the event log — so
  // a queue that cannot schedule must not be allowed to throw back through the
  // tool call and fail the run. Reclamation (§2.5) covers the thread instead.
  //
  // Arriving early is equally harmless: an unexpired, unanswered request
  // resolves to nothing and the job is a no-op (see resumePendingHitl). The
  // row is keyed so an answer can withdraw it, and it queues behind every user
  // message: an expiry that came due is never urgent.
  try {
    await enqueueJob(
      deps,
      {
        kind: 'expiry',
        threadId: i.threadId,
        runId,
        model: i.resume.model,
        agent: i.resume.agent,
        ...(i.resume.tokenBudget !== undefined ? { tokenBudget: i.resume.tokenBudget } : {}),
        ...(i.resume.costBudgetMicros !== undefined
          ? { costBudgetMicros: i.resume.costBudgetMicros }
          : {}),
        ...(i.resume.providerOptions ? { providerOptions: i.resume.providerOptions } : {}),
        ...(i.resume.state ? { state: i.resume.state } : {}),
        ...(i.resume.maxSteps ? { maxSteps: i.resume.maxSteps } : {}),
        ...(i.resume.dispatchedAt ? { dispatchedAt: i.resume.dispatchedAt } : {}),
      },
      {
        delaySeconds: Math.ceil((ttlMs + deps.config.reclaimGraceMs) / 1000),
        key: expiryJobKey(i.toolCallId), priority: PRIORITY_LOW,
      },
    );
  } catch (err) {
    // No expiry scheduled — the thread still heals on first touch (§2.5).
    if (!(err instanceof DuplicateJobError)) {
      ((deps.log ?? console) as { warn?: (m: string, ...r: unknown[]) => void }).warn?.(
        'park expiry not scheduled; reclamation covers the thread', { threadId: i.threadId, toolCallId: i.toolCallId, err },
      );
    }
  }
  // A session that ended before this park was written left its result.
  if (i.reason === REASON_SESSION) await sessionParked(deps, i.threadId, i.toolCallId);
}

/** The pending request behind a WAITING_FOR_INPUT thread, hydrated from the
 *  durable event log (§2.5). */
export interface PendingHitl {
  toolCallId: string;
  toolName: string;
  agentId: string | null;
  arguments: unknown;
  /** Calls waiting on this answer, innermost first (§2.7). */
  frames: HitlFrame[];
  /** The nested run that raised it; absent for a main-agent park. */
  nested?: NestedDescriptor;
  /** Epoch ms of the INPUT_REQUIRED event — the TTL clock (§2.5) */
  requestedAt: number;
  /** The park's own deadline, epoch ms; absent on a park recorded before
   *  per-park TTLs, which `hitlDeadline` reads as requestedAt + hitlTtlMs. */
  expiresAt?: number;
  /** REASON_APPROVAL, or the self-parking tool's word (§2.5). */
  reason?: string;
  /** The dispatch ticket, when the park recorded one. */
  resume?: ResumeInfo;
  /** Marks a park whose own call already has its result in the history, but
   *  whose unwind stopped part way (§2.7): a worker died, or a child failed,
   *  between one level and the next. Nothing is left to answer; the unwind
   *  carries on from `resumeFrame`, the first frame still waiting. */
  landed?: boolean;
  resumeFrame?: number;
  /** See ParkRequest.detachable. */
  detachable?: boolean;
  /** See ParkRequest.placeholder. */
  placeholder?: unknown;
}

/** Whether a park can be detached (see ParkRequest.detachable): the tool
 *  asked for it, it is not an approval, the main agent raised it, and its
 *  call has no result yet. */
export function canDetach(p: PendingHitl): boolean {
  return !!p.detachable && !isApprovalPark(p) && mainAgentPark(p);
}

/** A park the main agent raised itself: not a subagent's, nothing waiting
 *  on it above, not landed. Only such a park may be detached or skipped, so
 *  neither ever writes a spawnSubagent result. */
export function mainAgentPark(p: PendingHitl): boolean {
  return p.agentId === null && p.frames.length === 0 && !p.nested && !p.landed;
}

/** When a park stops being answerable, epoch ms. */
export function hitlDeadline(p: PendingHitl, config: { hitlTtlMs: number }): number {
  return p.expiresAt ?? p.requestedAt + config.hitlTtlMs;
}

/** Whether a human is the responder. */
export function isApprovalPark(p: Pick<PendingHitl, 'reason'>): boolean {
  return !p.reason || p.reason === REASON_APPROVAL;
}

export async function loadPendingHitl(
  deps: RuntimePorts,
  threadId: string,
): Promise<PendingHitl | null> {
  const pending = await deps.storage.events.latest(threadId, 'INPUT_REQUIRED');
  if (!pending) return null;
  return fromInputRequired(pending);
}

function fromInputRequired(pending: AgentEvent): PendingHitl {
  const p = pending.payload as {
    toolCallId: string;
    toolName: string;
    agentId?: string | null;
    arguments?: unknown;
    frames?: HitlFrame[];
    nested?: NestedDescriptor;
    reason?: string;
    expiresAt?: string;
    resume?: ResumeInfo;
    detachable?: boolean;
    placeholder?: unknown;
  };
  const expiresAt = p.expiresAt ? new Date(p.expiresAt).getTime() : NaN;
  return {
    toolCallId: p.toolCallId,
    toolName: p.toolName,
    agentId: p.agentId ?? null,
    arguments: p.arguments,
    // A park recorded before frames existed unwinds as a main-agent park.
    frames: p.frames ?? [],
    ...(p.nested ? { nested: p.nested } : {}),
    requestedAt: new Date(pending.createdAt).getTime(),
    ...(Number.isFinite(expiresAt) ? { expiresAt } : {}),
    ...(p.reason ? { reason: p.reason } : {}),
    ...(p.resume ? { resume: p.resume } : {}),
    ...(p.detachable ? { detachable: true } : {}),
    ...(p.placeholder !== undefined && p.placeholder !== null ? { placeholder: p.placeholder } : {}),
  };
}

/** Every approval on the thread that is still open (§2.7).
 *
 *  Derived from durable state, never cached: a request is settled once a tool
 *  result carries its `toolCallId` — in whichever stream owns it — or an
 *  INPUT_EXPIRED event names it. Both are already written on the settling
 *  path. A cached set would be a read-modify-write race between exactly the
 *  concurrent siblings this exists to serve, since Kv has no set operations. */
export async function loadOpenHitls(
  deps: RuntimePorts,
  threadId: string,
): Promise<PendingHitl[]> {
  const requested = await deps.storage.events.listByType(threadId, 'INPUT_REQUIRED');
  if (requested.length === 0) return [];

  const expired = new Set(
    (await deps.storage.events.listByType(threadId, 'INPUT_EXPIRED')).map(
      (e) => (e.payload as { toolCallId?: string } | null)?.toolCallId,
    ),
  );
  const answered = new Set<string>();
  for (const m of await deps.storage.messages.list(threadId, undefined)) {
    if (m.role !== 'tool') continue;
    for (const part of Array.isArray(m.content) ? m.content : []) {
      const id = (part as { toolCallId?: string } | null)?.toolCallId;
      if (id) answered.add(id);
    }
  }

  // Only the current run's parks. One an earlier run left behind can never be
  // answered: the run failed, or an edit cut its turns out of the history,
  // and its tool call may not even exist any more.
  const current = await currentRunId(deps, threadId);
  const open: PendingHitl[] = [];
  for (const e of requested) {
    const p = fromInputRequired(e);
    if (current && p.resume?.runId && p.resume.runId !== current) continue;
    if (!answered.has(p.toolCallId) && !expired.has(p.toolCallId)) {
      open.push(p);
      continue;
    }
    // Settled at its own level; is anything above still waiting?
    const waiting = p.frames.findIndex((f) => !answered.has(f.toolCallId));
    if (waiting >= 0) open.push({ ...p, landed: true, resumeFrame: waiting });
  }
  return open;
}

/** The §5.4 behavior: heal orphans first (§2.5), then record the answer in
 *  the handoff key and resume the run segment via the queue (§2.8) — the
 *  resumed worker appends the tool result and continues the loop.
 *  Answer-latest policy: only the most recent pending INPUT_REQUIRED is
 *  answerable (§2.7). */
export async function respond(deps: RuntimePorts, input: RespondInput): Promise<RespondResult> {
  await reclaimIfOrphaned(deps, input.threadId);

  const thread = await deps.storage.threads.get(input.threadId);
  // ANY open request is answerable, not just the newest (§2.7): one parent
  // step can park several nested runs at once, and each is answered on its
  // own. The run resumes when the last of them is settled.
  const open = await loadOpenHitls(deps, input.threadId);
  const match = open.find((p) => p.toolCallId === input.toolCallId && !p.landed);

  // A park the run detached is not open any more, but it still takes its
  // answer, whatever the thread is doing now.
  if (thread && !match) return respondDetached(deps, input);
  if (!thread || thread.state !== 'WAITING_FOR_INPUT' || !match) {
    return { delivered: false, error: NO_MATCH };
  }

  // Remaining-TTL expiry so a stale answer can never outlive its request: the
  // key vanishing is what makes the resumed segment treat the request as
  // unanswered (§2.5)
  const remainingSec = Math.max(
    60,
    Math.floor((hitlDeadline(match, deps.config) - Date.now()) / 1000),
  );
  // The first answer wins. A repeat, from a second tab or a retry, must not
  // overwrite it: an approval that can be rewritten after it was taken is a
  // suggestion, not an approval.
  const written = await deps.kv.set(
    hitlKey(input.toolCallId),
    JSON.stringify({ approved: input.approved, payload: input.payload }),
    { exSeconds: remainingSec, onlyIfNotExists: true },
  );
  if (!written) {
    // A segment that claimed the park for a steer got there first. Detached,
    // the park still takes its answer as a detached one (its PARK_DETACHED
    // entry may not be written yet; the open park has all that is needed).
    // Skipped, there is nothing left to answer.
    const marker = steerMarker(await deps.kv.get(hitlKey(input.toolCallId)));
    if (marker === 'detach') return answerDetached(deps, input, match);
    if (marker === 'skip') return { delivered: false, error: NO_MATCH };
    return { delivered: false, error: ALREADY_ANSWERED };
  }

  // Resume the run segment through the queue — same dispatch path as the
  // original run, rebuilt from the ticket persisted in the event payload.
  // A legacy park without a ticket falls back to the default handle.
  const requested = await deps.storage.events.listByType(input.threadId, 'INPUT_REQUIRED');
  const event = requested.find(
    (e) => (e.payload as { toolCallId?: string } | null)?.toolCallId === input.toolCallId,
  );
  const resume = (event?.payload as any)?.resume as ResumeInfo | undefined;
  // REUSE the parked run's id, never mint a new one: this dispatch and the
  // park's expiry job are the same run, and the lock must be able to tell
  // that. Bumping here would let both run and reply twice (§2.5).
  const runId = await currentRunId(deps, input.threadId);
  try {
    await enqueueJob(deps, {
      kind: 'resume',
      threadId: input.threadId,
      runId,
      model: resume?.model ?? thread.model,
      ...(resume
        ? {
            agent: resume.agent,
            ...(resume.tokenBudget !== undefined ? { tokenBudget: resume.tokenBudget } : {}),
            ...(resume.costBudgetMicros !== undefined
              ? { costBudgetMicros: resume.costBudgetMicros }
              : {}),
            ...(resume.providerOptions ? { providerOptions: resume.providerOptions } : {}),
            // The answer resumes the SAME run, so it must scope storage the same
            // way the parked segment did (§2.10).
            ...(resume.state ? { state: resume.state } : {}),
            ...(resume.maxSteps ? { maxSteps: resume.maxSteps } : {}),
            ...(resume.dispatchedAt ? { dispatchedAt: resume.dispatchedAt } : {}),
          }
        : {}),
    // One resume row per answer, keyed on the call: a second enqueue for the
    // same answer is refused by the queue itself.
    }, { key: resumeJobKey(input.toolCallId) });
  } catch (err) {
    if (err instanceof DuplicateJobError) return { delivered: false, error: ALREADY_ANSWERED };
    // The answer is withdrawn so a retry of the request can land it.
    await deps.kv.del(hitlKey(input.toolCallId)).catch(() => undefined);
    throw new Error(`resume dispatch: ${err instanceof Error ? err.message : String(err)}`);
  }
  await recordAnswer(deps, input, runId);
  await withdrawExpiry(deps, input.threadId, input.toolCallId);
  return { delivered: true };
}

const NO_MATCH = 'No matching pending input request';
const ALREADY_ANSWERED = 'This request was already answered';

/** Save HITL_RESPONSE in the thread record, as an entry of `runId` (the
 *  parked run), and send it to live tabs. It is written only once the
 *  answer is sure to stand (the resume, or the result, is queued), and
 *  before anything else that may fail. Saved, it
 *  is part of the run's record entries a snapshot replays, so a tab that
 *  reloads drops the park's card, as a live tab did. A notice, it was lost
 *  on reload, and every answered park of the run came back as waiting. Best
 *  effort: the answer is already taken, and the tool result the run writes
 *  next settles the park as well. A crash between the queue and this write
 *  leaves no entry: until the run takes the answer (for sibling parks, once
 *  the last of them is answered), a reload shows the park as waiting, and an
 *  answer to it is refused as already given. Written first instead, a failed
 *  queue would leave an answer on a park that is still open, which is worse. */
async function recordAnswer(deps: RuntimePorts, input: RespondInput, runId: string | undefined): Promise<void> {
  await publish(
    deps, input.threadId, 'HITL_RESPONSE',
    { toolCallId: input.toolCallId, approved: input.approved },
    runId,
  ).catch((err) => {
    ((deps.log ?? console) as { warn?: (m: string, ...r: unknown[]) => void }).warn?.(
      'answer not recorded', { threadId: input.threadId, toolCallId: input.toolCallId, err },
    );
  });
}

/** The park's own deadline is answered for: its row is withdrawn rather than
 *  left to be delivered as a no-op. Best-effort, like the row itself. */
async function withdrawExpiry(deps: RuntimePorts, threadId: string, toolCallId: string): Promise<void> {
  await deps.queue.cancel(expiryJobKey(toolCallId)).catch((err) => {
    ((deps.log ?? console) as { warn?: (m: string, ...r: unknown[]) => void }).warn?.(
      'park expiry row not withdrawn', { threadId, toolCallId, err },
    );
  });
}

/** The answer to a park the run detached (see ParkRequest.detachable). It
 *  does not resume the park: it goes in the run's inbox as a result, and the
 *  run that holds the thread takes it at a step boundary. The thread's state
 *  does not matter: the run may be working, parked on something else, or
 *  ended. */
async function respondDetached(deps: RuntimePorts, input: RespondInput): Promise<RespondResult> {
  const park = (await loadDetachedParks(deps, input.threadId)).find((p) => p.toolCallId === input.toolCallId);
  if (!park) return { delivered: false, error: NO_MATCH };
  return answerDetached(deps, input, park);
}

/** Queue the answer to a detached park as its result. */
async function answerDetached(deps: RuntimePorts, input: RespondInput, park: PendingHitl): Promise<RespondResult> {
  const remainingMs = hitlDeadline(park, deps.config) - Date.now();
  if (remainingMs <= 0) return { delivered: false, error: 'This request has expired' };
  // The first answer wins, as for an open park. The key stays as the guard
  // against a second answer until it lapses.
  const written = await deps.kv.set(
    hitlDetachedKey(input.toolCallId),
    JSON.stringify({ approved: input.approved, payload: input.payload }),
    { exSeconds: Math.max(60, Math.floor(remainingMs / 1000)), onlyIfNotExists: true },
  );
  if (!written) return { delivered: false, error: ALREADY_ANSWERED };
  try {
    await queueParkResult(
      deps, input.threadId, park, input.approved ? 'finished' : 'denied', input.approved, input.payload,
    );
  } catch (err) {
    // The answer is taken back, so a retry of the request (or the park's
    // expiry) can land it. A crash between the two writes can still lose
    // it: the key then refuses every later answer until it lapses.
    await deps.kv.del(hitlDetachedKey(input.toolCallId)).catch(() => {});
    throw err;
  }
  // The answer belongs to the run that made the park, which may be over.
  await recordAnswer(deps, input, park.resume?.runId);
  await withdrawExpiry(deps, input.threadId, input.toolCallId);
  // The thread's current run takes it. The park's ticket only fits that run
  // when the park is its own.
  const runId = await currentRunId(deps, input.threadId);
  const ticket = park.resume && park.resume.runId === runId ? park.resume : undefined;
  await poke(deps, input.threadId, runId, park.resume?.agent ?? '', ticket).catch((err) => {
    (deps.log ?? console).error('wake not queued; a later look takes the result', {
      threadId: input.threadId, toolCallId: input.toolCallId, err,
    });
  });
  return { delivered: true };
}

/** Save a detached park's result in the inbox, then set the hint. */
export async function queueParkResult(
  deps: RuntimePorts,
  threadId: string,
  p: PendingHitl,
  status: 'finished' | 'denied' | 'timed_out',
  approved: boolean,
  payload: unknown,
): Promise<void> {
  await publish(deps, threadId, 'PARK_RESULT_QUEUED', {
    toolCallId: p.toolCallId,
    toolName: p.toolName,
    runId: p.resume?.runId ?? '',
    status,
    approved,
    payload: payload ?? null,
    agent: p.resume?.agent ?? '',
  });
  await setInboxHint(deps, threadId);
}

/** Parks a run detached whose result has not come back yet (see
 *  ParkRequest.detachable), from any run on the thread. */
export async function loadDetachedParks(deps: RuntimePorts, threadId: string): Promise<PendingHitl[]> {
  const events = await deps.storage.events.list(threadId, {
    types: ['INPUT_REQUIRED', 'PARK_DETACHED', 'PARK_RESULT_QUEUED'],
  });
  const detached = new Set<string>();
  const queued = new Set<string>();
  for (const e of events) {
    const id = (e.payload as { toolCallId?: string } | null)?.toolCallId;
    if (!id) continue;
    if (e.type === 'PARK_DETACHED') detached.add(id);
    if (e.type === 'PARK_RESULT_QUEUED') queued.add(id);
  }
  return events
    .filter((e) => e.type === 'INPUT_REQUIRED')
    .map(fromInputRequired)
    .filter((p) => detached.has(p.toolCallId) && !queued.has(p.toolCallId));
}

/** Queue a poke (a `wake` job) so a run that is idle or parked looks at its
 *  inbox. It carries the run's ticket: the one given, else an open park's,
 *  else the run record's. With none of these it names the thread's model and
 *  `agentName`. Housekeeping: it has no enqueue time, so it is never counted
 *  against `maxQueueWaitMs`. */
export async function poke(
  deps: RuntimePorts,
  threadId: string,
  runId: string | undefined,
  agentName: string | undefined,
  ticket?: ResumeInfo,
): Promise<void> {
  const thread = await deps.storage.threads.get(threadId);
  if (!thread) return;
  let resume = ticket;
  if (!resume && thread.state === 'WAITING_FOR_INPUT') {
    resume = (await loadOpenHitls(deps, threadId)).find((p) => p.resume)?.resume;
  }
  if (resume) {
    await enqueueJob(deps, {
      kind: 'wake',
      threadId,
      runId,
      model: resume.model,
      // An empty agent on the ticket falls back to the caller's agent.
      ...(resume.agent || agentName ? { agent: resume.agent || agentName } : {}),
      ...(resume.tokenBudget !== undefined ? { tokenBudget: resume.tokenBudget } : {}),
      ...(resume.costBudgetMicros !== undefined ? { costBudgetMicros: resume.costBudgetMicros } : {}),
      ...(resume.providerOptions ? { providerOptions: resume.providerOptions } : {}),
      ...(resume.state ? { state: resume.state } : {}),
      ...(resume.maxSteps ? { maxSteps: resume.maxSteps } : {}),
      ...(resume.dispatchedAt ? { dispatchedAt: resume.dispatchedAt } : {}),
    });
    return;
  }
  // A failed read is the caller's to log: a poke with the wrong budget or
  // agent would be worse than none.
  const rec = runId ? await deps.admin.runs.get(runId) : null;
  const agent = rec?.agent || agentName;
  await enqueueJob(deps, {
    kind: 'wake',
    threadId,
    runId,
    model: rec?.model ?? thread.model,
    ...(agent ? { agent } : {}),
    ...(rec?.costBudgetMicros ? { costBudgetMicros: rec.costBudgetMicros } : {}),
    ...(rec?.maxSteps ? { maxSteps: rec.maxSteps } : {}),
    ...(rec?.runState ? { state: rec.runState } : {}),
    ...(rec?.providerOptions ? { providerOptions: rec.providerOptions as ProviderOptions } : {}),
    ...(rec?.tokenBudget ? { tokenBudget: rec.tokenBudget } : {}),
  });
}

/** How long an approved tool's output is kept for a retry that has to land
 *  it: far past any retry backoff. */
const HITL_DONE_TTL_SECONDS = 24 * 60 * 60;

/** Run a call a human (or a job) answered yes to (§2.5): the same tool, with
 *  the answer's payload on its `approval`, and the same context a live call
 *  gets. Used for an approved park and for a detached park's result.
 *
 *  The output is kept under `hitlDoneKey` the moment it returns, so a worker
 *  that dies before the result is saved does not run the tool a second time
 *  on the retry: the retry reuses the output. A tool that fails gives
 *  `{ error }`: the model reads it as the call's result. */
export async function runApprovedTool(
  deps: RuntimePorts,
  threadId: string,
  call: { toolCallId: string; toolName: string; arguments: unknown },
  target: { execute?: (args: unknown, opts: unknown) => Promise<unknown> } | undefined,
  payload: unknown,
  signal: AbortSignal,
  state: AgentRunState,
  toolRun: ToolRun,
): Promise<unknown> {
  if (!target?.execute) return { error: `Unknown tool: ${call.toolName}` };

  const done = await deps.kv.get(hitlDoneKey(call.toolCallId));
  if (done !== null) return JSON.parse(done); // it already ran

  let result: unknown;
  try {
    // The approved call is a sandbox call like a live one: the hook runs
    // after it the same way.
    result = await callWithSandboxHook(toolRun, call.toolName, call.toolCallId, () => false, (run) =>
      // Through the session wrapper too: an approved call may start a
      // session, and its park gives a placeholder, as on a live call.
      withSessionCall(run ?? toolRun, {
        toolCallId: call.toolCallId,
        abortSignal: signal,
        // The resumed tool gets the same context a live one does (§2.10).
        state,
        publishEvent: (type: string, p: unknown, options?: { durable?: boolean }) =>
          publishEvent(deps, threadId, type, p, options),
        // What the human sent back with the approval (§2.5): answers to
        // the questions the tool asked, a corrected value, a reason.
        approval: { payload },
        threadId,
        runId: toolRun.runId,
        [TOOL_RUN]: run ?? toolRun,
      }, (o) => target.execute!(call.arguments, o)));
  } catch (err) {
    result = { error: err instanceof Error ? err.message : String(err) };
  }
  await deps.kv.set(hitlDoneKey(call.toolCallId), JSON.stringify(result ?? null), {
    exSeconds: HITL_DONE_TTL_SECONDS,
  });
  return result;
}
