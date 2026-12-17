import type { CallRisk, Risk, ToolKind } from './types.js';
import type { RunFinishInfo, RuntimePorts } from '../ports/runtime.js';
import type { ExecutionState, JobKind, ProviderOptions, ResumeInfo, RunPatch, UsageTotals } from './types.js';
import { wireId } from './types.js';
import { compactContext, compactionLine, historyTokens, isContextOverflow } from './context.js';
import type { TokenAttribution } from './usage.js';
import { markPromptCaching } from './cache.js';
import { FINISH_CHECK_SOURCE, HOST_NOTE_TYPE, promptMessages, repairDanglingToolCalls } from './messages.js';
import { mergeProviderOptions } from './types.js';
import type { RegisteredAgent } from './agent.js';
import type { RunDeltas } from '../ports/admin.js';
import {
  DEFAULT_PLACEHOLDER,
  expiryJobKey,
  hitlDoneKey,
  hitlDetachedKey,
  hitlKey,
  isApprovalPark,
  STEER_DETACH_MARKER,
  STEER_SKIP_MARKER,
  steerMarker,
  loadDetachedParks,
  loadOpenHitls,
  poke,
  queueParkResult,
  runApprovedTool,
  withHitl,
  hitlDeadline,
  type PendingHitl,
  commitParks,
  ParkBox,
} from './hitl.js';
import { ACTIVE_STATES, publish, publishEvent, runStatePayload, transition, withPublishEvent } from './publish.js';
import { closeNested, nestedRawTools, RunSlots, runNestedAgent, spawnSubagentTool, type SubagentCtx } from './subagent.js';
import {
  attemptsKey, COUNTER_TTL_SECONDS, counterScope, currentRunId, inboxClaimKey, inboxKey, interruptKey, redriveKey, resumeCheckKey,
  runIdKey,
} from './keys.js';
import { withRunState, type AgentRunState } from './state.js';
import { withToolRun, type ToolRun } from './builtin/run.js';
import { releaseRunSandbox } from './builtin/sandbox.js';
import { isPermanentError } from './permanent.js';
import { FinishCheck, runLoop, seedRunLedger, Steering, type LoopOutcome } from './loop.js';
import {
  agentLookup, hostLookup, keepTools, listSessions, loadSessionLink, manageSessionsTool, sessionOfPark,
  endParkedSession, timeOutSession, withSessionNote, reportToMainTool, SESSION_PROMPT, type SessionHost,
} from './session.js';
import { enqueueJob, Lease, parseLockValue, runLockKey, RunLockLostError } from './lease.js';
import { activeSegment, closeLostSegment, openSegment, type SegmentStream } from './segment.js';
import type { StreamEnd } from './stream-events.js';
import { closeOpenParks, closePark } from './stop.js';
import { dropInterrupt, loadInbox, staleClaim, steerDecision, type InboxItem, takeInbox, unqueueMessages, type TakeContext } from './inbox.js';
import { run } from './run.js';
import { withDefaultTools } from './builtin/index.js';
import { callOnFinish, isTerminal, runBill, settleEndedRun, settleRun } from './settle.js';
import { DuplicateJobError, PRIORITY_LOW } from '../ports/queue.js';

export { countTokens } from './usage.js';
// executeStep and the loop live in ./loop.js so a nested run can share them
// without engine ↔ subagent becoming a cycle (§2.7).
export { executeStep, isParked, runLoop, type LoopInput, type LoopOutcome, type RunLedger, type StepResult } from './loop.js';


/** A cap (§2.1, §4) is absent, 0 (no cap from this level: the next level's
 *  applies), or a positive number. A negative or non-finite one is a bug in
 *  the caller and is refused, never read as "no cap". The same rule as the Go
 *  runtime, whose zero value can only mean "not set". */
export function validateTokenBudget(value: number | undefined, label: string): void {
  if (value !== undefined && (!Number.isFinite(value) || value < 0)) {
    throw new Error(`${label} must be zero or a positive number`);
  }
}

/** The first cap set, widest last: run input → agent spec → config. 0 and
 *  absent both fall through to the next level. */
function firstCap(...levels: Array<number | undefined>): number | undefined {
  return levels.find((v) => v !== undefined && v > 0);
}

/** Tools the engine treats as destructive: parked behind parkForApproval
 *  (§2.5) instead of executing directly. Purely a marker — see withHitl. */
export function markRequiresConfirmation<T extends object>(t: T): T {
  return Object.assign(t, { requiresConfirmation: true });
}

/** Give a tool its risk and kind: which approval modes run its calls
 *  without asking (see ApprovalMode). A tool with a risk above low needs no
 *  `markRequiresConfirmation`: the mode decides. `riskOf` gives each call
 *  its own risk from its input instead. */
export function markRisk<T extends object>(
  t: T,
  risk: Risk | ((input: any) => Partial<CallRisk> | Promise<Partial<CallRisk>>),
  kind: ToolKind = 'other',
): T {
  return Object.assign(t, typeof risk === 'function' ? { riskOf: risk } : { risk, kind });
}

/** Is this approval settled yet (§2.7)? Read-only on purpose: with several
 *  open at once, nothing may be executed until EVERY one is ready, or a
 *  redelivery would run half of them and then leave the thread parked with
 *  those verdicts already consumed. */
async function verdictReady(
  deps: RuntimePorts,
  pending: PendingHitl,
): Promise<'answered' | 'expired' | 'open'> {
  if (pending.landed) return 'answered'; // its result is in the history already
  // A steer marker is the segment's own claim, not an answer.
  const raw = await deps.kv.get(hitlKey(pending.toolCallId));
  if (raw && !steerMarker(raw)) return 'answered';
  return Date.now() >= hitlDeadline(pending, deps.config) ? 'expired' : 'open';
}

/** Turn a settled approval into the tool result the conversation will carry
 *  (§2.5): run the approved tool, record the denial, or convert an expired
 *  request into the timeout denial ("user had no response"). Reports whether
 *  the request expired.
 *
 *  Nothing here is consumed: the answer stays until its result is in the
 *  history (see landVerdict). An approved tool's output is kept under
 *  `hitlDoneKey` the moment it returns, so a worker that dies before the
 *  result is saved does not run the tool a second time on the retry: the
 *  retry reuses the output.
 *
 *  The tool failure is surfaced TO THE MODEL as the tool result — the verdict
 *  arrives from a different process than the one that ran the model, so the
 *  conversation always stays executable. */
async function settleVerdict(
  deps: RuntimePorts,
  threadId: string,
  pending: PendingHitl,
  target: { execute?: (args: unknown, opts: unknown) => Promise<unknown> } | undefined,
  signal: AbortSignal,
  state: AgentRunState,
  toolRun: ToolRun,
): Promise<{ result: unknown; expired: boolean }> {
  const raw = await deps.kv.get(hitlKey(pending.toolCallId));
  if (!raw || steerMarker(raw)) {
    // A park on a session that ran out of time: the session is stopped, and
    // the tool runs again with "timed_out", so it can finish its own work.
    const h = sessionOfPark(pending);
    if (h && !raw) {
      const res = await timeOutSession(deps, h, hostLookup(toolRun.sessions));
      const written = await deps.kv.set(hitlKey(pending.toolCallId), JSON.stringify({ approved: true, payload: res }), {
        exSeconds: 3600, onlyIfNotExists: true,
      });
      // The session's own answer got there first.
      if (!written) return settleVerdict(deps, threadId, pending, target, signal, state, toolRun);
      const result = await runApprovedTool(deps, threadId, pending, target, res, signal, state, toolRun);
      return { result, expired: false };
    }
    return { result: { responded: false, cancelled: true, reason: 'timeout' }, expired: true };
  }

  const answer = JSON.parse(raw) as HitlAnswer;
  if (!answer.approved) return { result: { denied: true }, expired: false };
  const result = await runApprovedTool(deps, threadId, pending, target, answer.payload, signal, state, toolRun);
  return { result, expired: false };
}

/** Clear a verdict once its result is in the history (§2.5): the answer and
 *  the kept output go, and an expiry is published. Before that, a retry must
 *  still find both. */
async function landVerdict(
  deps: RuntimePorts,
  threadId: string,
  pending: PendingHitl,
  expired: boolean,
): Promise<void> {
  if (expired) await publish(deps, threadId, 'INPUT_EXPIRED', { toolCallId: pending.toolCallId });
  await deps.kv.del(hitlKey(pending.toolCallId));
  await deps.kv.del(hitlDoneKey(pending.toolCallId));
}

/** A result the resume saved, on the resume's run stream: a live tool's
 *  result goes out as its chunk, but a verdict's is only ever saved. */
async function streamToolResult(
  deps: RuntimePorts,
  threadId: string,
  agentId: string | null | undefined,
  toolCallId: string,
  toolName: string,
  result: unknown,
): Promise<void> {
  const seg = activeSegment(deps, threadId);
  if (!seg) return;
  const chunk = { type: 'tool-result', toolCallId, toolName, result: result ?? null };
  await (agentId
    ? seg.forward('SUBAGENT_CHUNK', { agentId, chunk }, true)
    : seg.forward('CHUNK', chunk, true));
}

/** Detach a park so its run can go on (see ParkRequest.detachable): the call
 *  gets the placeholder as its result now, and the job's real result comes
 *  back later as a notice. The answer's key and the expiry row are left as
 *  they are: the park still takes its answer, and still times out.
 *
 *  PARK_DETACHED is written first. If the placeholder then fails, the park
 *  is still open and keeps its marker, so the next segment detaches it
 *  again. The other order could lose the job's result: a park with its
 *  placeholder but no PARK_DETACHED is neither open nor detached. */
async function detachPark(deps: RuntimePorts, threadId: string, p: PendingHitl, runId: string): Promise<void> {
  const placeholder = p.placeholder ?? DEFAULT_PLACEHOLDER;
  await publish(deps, threadId, 'PARK_DETACHED', {
    toolCallId: p.toolCallId,
    toolName: p.toolName,
    runId,
    expiresAt: new Date(hitlDeadline(p, deps.config)).toISOString(),
  });
  await deps.storage.messages.append(threadId, {
    role: 'tool',
    agentId: null,
    content: [{ type: 'tool-result', toolCallId: p.toolCallId, toolName: p.toolName, result: placeholder }],
  });
  await streamToolResult(deps, threadId, null, p.toolCallId, p.toolName, placeholder);
}

/** Close a park an interrupt skips: one that cannot detach. An approval is
 *  denied, any other park cancelled, and a late answer then finds nothing to
 *  answer. */
async function skipPark(deps: RuntimePorts, threadId: string, p: PendingHitl): Promise<void> {
  const reason = 'the user sent a new message';
  const cancelled = { cancelled: true, reason };
  await closePark(deps, threadId, p, isApprovalPark(p) ? { denied: true, reason } : cancelled, cancelled);
  await publish(deps, threadId, 'INPUT_EXPIRED', { toolCallId: p.toolCallId, reason: 'steered' });
  // Nothing waits on a skipped session any more: it is stopped, once its park
  // is closed, so its end cannot answer the park too. No agent is at hand
  // here; the stopped run is settled by the late-settle sweep.
  const skipped = sessionOfPark(p);
  if (skipped) await endParkedSession(deps, skipped, 'cancelled', reason);
  // The skip marker stays in the answer's key until it lapses: a late answer
  // meets it and is refused.
  await deps.queue.cancel(expiryJobKey(p.toolCallId)).catch((err) => {
    ((deps.log ?? console) as { warn?: (m: string, ...r: unknown[]) => void }).warn?.(
      'park expiry row not withdrawn', { threadId, toolCallId: p.toolCallId, err },
    );
  });
}

/** Land a settled verdict and unwind whatever was waiting on it (§2.7).
 *
 *  The verdict belongs to the stream that asked — the main agent's, or a
 *  nested run's. When a nested run asked, its own loop is re-entered from its
 *  persisted turns and its result is handed to the call waiting one level up,
 *  repeating until the main agent's `spawnSubagent` call is answered. A park
 *  that already landed (see PendingHitl.landed) carries on from the first
 *  level still waiting.
 *
 *  A child that fails on the way up is reported to the level above as the
 *  delegation's result, exactly as a live spawnSubagent reports it, so one
 *  failed child never leaves the whole thread stuck waiting.
 *
 *  Returns false when the unwind parked again, or a user stopped it: the
 *  thread stays as it is and a later dispatch picks up from there. */
async function unwindVerdict(
  deps: RuntimePorts,
  threadId: string,
  pending: PendingHitl,
  settled: { result: unknown; expired: boolean } | null,
  subCtx: SubagentCtx | null,
  signal: AbortSignal,
): Promise<boolean> {
  let start = 0;
  // `producer` is whoever must now run to produce the next result. Undefined
  // means the main agent, whose loop the caller re-enters itself.
  let producer = pending.nested;
  if (pending.landed) {
    start = pending.resumeFrame ?? 0;
    if (start > 0) producer = pending.frames[start - 1]!.nested;
  } else {
    await deps.storage.messages.append(threadId, {
      role: 'tool',
      agentId: pending.agentId,
      content: [
        {
          type: 'tool-result',
          toolCallId: pending.toolCallId,
          toolName: pending.toolName,
          result: settled?.result,
        },
      ],
    });
    await streamToolResult(deps, threadId, pending.agentId, pending.toolCallId, pending.toolName, settled?.result);
    await landVerdict(deps, threadId, pending, settled?.expired ?? false);
  }

  for (let i = start; i < pending.frames.length; i += 1) {
    const frame = pending.frames[i]!;
    if (!producer || !subCtx) break;

    let handed: unknown;
    try {
      const outcome = await runNestedAgent(subCtx, producer, null, signal, pending.frames.slice(i));
      if (outcome.parked) return false; // parked again, one level down
      if (outcome.aborted) return false; // user stop mid-unwind (§2.1)
      // A child whose stream ended with no finish did not finish.
      if (outcome.interrupted) throw new Error(`step ${outcome.steps + 1} ended without a finish`);

      const run = await deps.admin.runs.get(producer.agentId).catch(() => null);
      if (run) await closeNested(subCtx, run, outcome, { state: 'COMPLETED', result: { text: outcome.text } });
      await publish(deps, threadId, 'SUBAGENT_COMPLETED', { agentId: producer.agentId });
      // Hand the capped result to the call one level up (§2.6)
      handed = {
        agentId: producer.agentId,
        result: outcome.text.slice(0, deps.config.subagentResultCapChars),
      };
    } catch (err) {
      if (signal.aborted || (await deps.kv.get(`agent:state:${threadId}`)) === 'CANCELLED') {
        return false; // user stop mid-unwind (§2.1)
      }
      const message = err instanceof Error ? err.message : String(err);
      const run = await deps.admin.runs.get(producer.agentId).catch(() => null);
      if (run) await closeNested(subCtx, run, null, { state: 'FAILED', error: message });
      await publish(deps, threadId, 'SUBAGENT_FAILED', {
        agentId: producer.agentId,
        state: 'FAILED',
        error: message,
      });
      handed = { agentId: producer.agentId, error: message };
    }

    await deps.storage.messages.append(threadId, {
      role: 'tool',
      agentId: frame.agentId,
      content: [
        { type: 'tool-result', toolCallId: frame.toolCallId, toolName: 'spawnSubagent', result: handed },
      ],
    });
    await streamToolResult(deps, threadId, frame.agentId, frame.toolCallId, 'spawnSubagent', handed);
    producer = frame.nested;
  }
  return true;
}

/** Sum this segment onto the run's record and stamp how it ended (§2.9). */
async function closeRunRecord(
  deps: RuntimePorts,
  runId: string,
  f: FinalizeInput,
): Promise<Date> {
  let endedAt = new Date();
  try {
    const prior = await deps.admin.runs.get(runId);
    if (!prior) return endedAt; // a run started before §2.9, or a foreign dispatch
    // stop() already records when the user ended this run. Worker teardown
    // may add usage, but must not move that timestamp or undo cancellation.
    const cancelled = prior.state === 'CANCELLED';
    if (cancelled && prior.endedAt) endedAt = new Date(prior.endedAt);
    await deps.admin.runs.patch(runId, {
      state: cancelled ? 'CANCELLED' : f.state,
      stopReason: cancelled ? 'cancelled' : f.stopReason,
      ...(f.error ? { error: f.error } : {}),
      endedAt,
      durationMs: endedAt.getTime() - new Date(prior.startedAt).getTime(),
    });
    // The counters are added in the store, not read and written back here: a
    // nested run and its parent can close at the same moment.
    await deps.admin.runs.increment(runId, deltasOf(f.steps ?? 0, f.attribution));
  } catch {
    // Observability must never be able to fail a run that otherwise succeeded.
  }
  return endedAt;
}

/** A segment's steps and tokens as counters to add to its run. */
function deltasOf(steps: number, a: TokenAttribution): RunDeltas {
  return {
    steps, inputTokens: a.inputTokens, cachedInputTokens: a.cachedInputTokens,
    outputTokens: a.outputTokens, totalTokens: a.totalTokens,
  };
}

/** Close a run record that can never be worked on again (§2.9): the thread is
 *  gone, or a newer run replaced this one. Without this the record stays
 *  open for ever and every "in flight" count carries it. */
export async function closeIfOpen(
  deps: RuntimePorts,
  runId: string | undefined,
  stopReason: FinalizeInput['stopReason'],
) {
  if (!runId) return;
  const rec = await deps.admin.runs.get(runId).catch(() => null);
  if (!rec || rec.endedAt) return;
  await closeRunRecord(deps, runId, {
    state: 'CANCELLED',
    stopReason,
    tokensUsed: 0,
    attribution: { inputTokens: 0, cachedInputTokens: 0, outputTokens: 0, totalTokens: 0 },
    runId,
  });
}

/** Finalise a run as FAILED on both homes AND keep why (§2.9). The reason used
 *  to be dropped entirely, so an operator could see that something failed but
 *  never what. */
async function failRun(
  deps: RuntimePorts,
  agent: RegisteredAgent | null,
  threadId: string,
  runId: string | undefined,
  error: string,
): Promise<void> {
  // A run that fails is done with its sandbox. Only one this run made is
  // ended, so a newer run that got the thread keeps its own.
  await releaseRunSandbox(deps, threadId, runId, false);
  // A failed run still spent money on the steps it did make (§4), so it
  // settles like any other end. Settled even with no hook, so the late sweep
  // does not keep coming back to it.
  const bill = await runBill(deps, threadId, runId);
  const info: RunFinishInfo = {
    threadId, ...(runId ? { runId } : {}), state: 'FAILED', stopReason: 'failed', cancelled: false, error,
    tokensUsed: bill.usage.totalTokens,
    attribution: { inputTokens: 0, cachedInputTokens: 0, outputTokens: 0, totalTokens: 0 },
    steps: 0,
    usage: bill.usage,
    ...(bill.error !== undefined ? { usageError: bill.error } : {}),
  };
  const { reached } = await settleRun(deps, agent, info);
  // Only while the thread is still this run's and still going: a stop or a
  // newer run that got there first keeps its own ending (§3.4).
  if (!(await transition(deps, threadId, { from: ACTIVE_STATES, to: 'FAILED', runId }))) {
    (deps.log ?? console).error('run not failed: the thread has moved on', { threadId, runId, reason: error });
    return;
  }
  let endedAt = new Date();
  if (runId) {
    endedAt = await closeRunRecord(deps, runId, {
      state: 'FAILED',
      stopReason: 'failed',
      tokensUsed: 0,
      attribution: { inputTokens: 0, cachedInputTokens: 0, outputTokens: 0, totalTokens: 0 },
      error,
      runId,
    });
  }
  await publish(deps, threadId, 'STATE_CHANGE', {
    state: 'FAILED', stopReason: 'failed', error, endedAt, ...(runId ? { runId } : {}),
  });
  // onFinish fires on every end, a failure included, once.
  if (reached) await callOnFinish(deps, agent, info);
}

/** The notes the finish check already added in a run, in its earlier
 *  segments (a park, a retry). A run with no id has none. */
async function countFinishNotes(deps: RuntimePorts, threadId: string, runId: string | undefined): Promise<number> {
  if (!runId) return 0;
  const messages = await deps.storage.messages.list(threadId, { agentId: null });
  let n = 0;
  for (const m of messages) {
    if (m.role !== 'user' || !Array.isArray(m.content)) continue;
    for (const p of m.content as Array<{ type?: unknown; source?: unknown; runId?: unknown }>) {
      if (p?.type === HOST_NOTE_TYPE && p.source === FINISH_CHECK_SOURCE && p.runId === runId) n += 1;
    }
  }
  return n;
}

/** Whether this run already made its last step in an earlier delivery
 *  (§2.8): a worker saved the step that answered, then died before the run
 *  ended. Every run appends its own user turn when it is dispatched, so a
 *  main-agent history that ends in an assistant message with no tool calls can
 *  only be this run's answer. A run already settled is finished too. The text
 *  is that answer, for a generate-text run's result. */
async function finishedEarlier(
  deps: RuntimePorts,
  threadId: string,
  runId?: string,
): Promise<{ done: boolean; text: string }> {
  const no = { done: false, text: '' };
  if (!runId) return no;
  const rec = await deps.admin.runs.get(runId).catch(() => null);
  const settled = !!rec?.settledAt;
  const messages = await deps.storage.messages.list(threadId, { agentId: null }).catch(() => null);
  const last = messages?.at(-1);
  if (!last || last.role !== 'assistant') return { done: settled, text: '' };
  const parts: any[] = typeof last.content === 'string'
    ? [{ type: 'text', text: last.content }]
    : Array.isArray(last.content) ? last.content : [];
  if (parts.some((p) => p?.type === 'tool-call')) return { done: settled, text: '' }; // the loop was not done
  return { done: true, text: parts.filter((p) => p?.type === 'text').map((p) => p.text ?? '').join('') };
}

/** Resolve every parked request at segment start (§2.5, §2.7) and flip the
 *  thread back to RUNNING. Returns false when at least one approval is still
 *  open within its TTL: the dispatch is an at-least-once redelivery and the
 *  thread stays parked. `rawTools` must be the UNWRAPPED main toolset. */
async function resumePendingHitl(
  deps: RuntimePorts,
  threadId: string,
  open: PendingHitl[],
  rawTools: Record<string, any>,
  subCtx: SubagentCtx | null,
  signal: AbortSignal,
  state: AgentRunState,
  runId: string | undefined,
  toolRun: ToolRun,
): Promise<boolean> {
  // Readiness first, side effects second: the thread resumes only when EVERY
  // open approval has been answered or has expired (§2.7).
  const states = await Promise.all(open.map((p) => verdictReady(deps, p)));
  if (states.includes('open')) return false; // redelivery no-op (§2.8)

  let expiredAny = false;
  for (const pending of open) {
    // A nested run's tools come from the delegation config, not the main
    // agent's set — the approved tool has to be resolved where it lives.
    const target =
      pending.agentId === null
        ? rawTools[pending.toolName]
        : subCtx
          ? nestedRawTools(subCtx, pending.nested)[pending.toolName]
          : undefined;

    const settled = pending.landed
      ? null
      : await settleVerdict(deps, threadId, pending, target, signal, state, {
          ...toolRun,
          agentId: pending.agentId,
          ...(pending.agentId !== null && subCtx ? { agentName: pending.nested?.name } : {}),
        });
    if (settled?.expired) expiredAny = true;
    if (!(await unwindVerdict(deps, threadId, pending, settled, subCtx, signal))) return false;
  }

  // A stop that landed while the verdicts were applied wins: the thread stays
  // CANCELLED and this segment goes no further (§3.4).
  if (!(await transition(deps, threadId, { from: ['WAITING_FOR_INPUT'], to: 'RUNNING', runId }))) {
    return false;
  }
  await publish(deps, threadId, 'STATE_CHANGE', await runStatePayload(deps, 'RUNNING', runId));
  void expiredAny;
  return true;
}

interface HitlAnswer {
  approved: boolean;
  payload?: unknown;
}

/** The engine (§2.1, §5.6). Worker-side only — runs are dispatched via the
 *  queue (§2.8) and may outlive any HTTP response.
 *
 *  Execution is a platform-owned loop of single-round-trip steps
 *  (`executeStep`, maxSteps: 1): after EVERY step the produced messages are
 *  persisted, so a worker that dies mid-run resumes from the last step, and
 *  every continuation decision — tool results ready, budget spent, step
 *  ceiling, HITL park, user stop — is made here between steps, never inside
 *  the SDK.
 *
 *  Concurrency: acquires the per-thread run lock (`agent:lock:{threadId}`,
 *  SET NX + lease) before any work, and renews it while it works — two
 *  workers can never run one thread, and a crashed worker's lock expires
 *  instead of blocking forever (§3.4). Returns 'lock-conflict' when the lock
 *  is held, so callers can tell a genuine no-op apart from a completed run,
 *  and 'lock-lost' when the lock could not be kept. */
export interface ExecuteInput {
  threadId: string;
  model: string;
  /** This dispatch's run id (§2.1). A job without one keeps the old
   *  behavior: no staleness check, and no redrive on a lock conflict. */
  runId?: string;
  /** The job's delivery id (see `RunJob.dispatchId`). Absent on a call that
   *  did not come off the queue; the lock then makes one up. */
  dispatchId?: string;
  /** Epoch ms at enqueue, for the queue-wait measurement (§2.9). */
  enqueuedAt?: number;
  /** The run's state (§2.10) — carried so a redrive keeps it. */
  state?: AgentRunState;
  tokenBudget?: number;
  /** The run's money cap (§4), carried on the dispatch so the worker enforces
   *  what the caller asked for. */
  costBudgetMicros?: number;
  providerOptions?: ProviderOptions;
  /** The run's own step cap (§2.1); 0 or absent keeps the config's. */
  maxSteps?: number;
  /** Epoch ms of the run's first dispatch (see RunJob.dispatchedAt). */
  dispatchedAt?: number;
  /** The caller's tenant (see RunJob.partitionKey). */
  partitionKey?: string;
  /** Why the job exists (see RunJob.kind). */
  kind?: JobKind;
  /** Aborted when the worker is shutting down. The segment stops at once and
   *  the job goes back on the queue without spending an attempt: a shutdown
   *  is not the run's fault. */
  signal?: AbortSignal;
}

/** 'executed'      — this worker ran the segment (or it was a legitimate no-op).
 *  'lock-conflict' — someone else holds the thread's run lock; nothing ran.
 *  'stale'         — a NEWER run owns the thread; this job must do nothing.
 *  'lock-lost'     — this worker held the lock and could not keep it; the
 *                    segment ended early and the job should come back once
 *                    the lock is free. Every step it finished is persisted. */
export type ExecuteOutcome = 'executed' | 'lock-conflict' | 'stale' | 'lock-lost';

export async function execute(
  deps: RuntimePorts,
  agent: RegisteredAgent,
  input: ExecuteInput,
): Promise<ExecuteOutcome> {
  const { threadId, runId } = input;
  const abort = new AbortController();

  validateTokenBudget(input.tokenBudget, 'tokenBudget');
  validateTokenBudget(input.costBudgetMicros, 'costBudgetMicros');

  /** True once the thread has started a NEWER run than this one (§2.1). */
  const stale = async () =>
    runId !== undefined && (await deps.kv.get(runIdKey(threadId))) !== runId;

  // The lock names this run and this delivery of it (§3.4), so a later
  // conflict can tell a duplicate of THIS job apart from another delivery of
  // the same run and from an older run that is still finishing.
  const lease = await Lease.acquire(deps, threadId, runId, input.dispatchId);
  if (!lease) return 'lock-conflict'; // another worker owns this thread (§2.8)
  // Renewed until released, not only while the model runs: finalize is a
  // write too. A lease that cannot be kept ends the segment at once — and is
  // told apart from a user stop, which ends it the same way.
  lease.keep(() => abort.abort());

  // Token budget (§2.1 safety cap) — precedence: execute input → spec →
  // config. Checked BETWEEN steps: the finished step is always kept in full,
  // nothing is aborted mid-generation. This is NOT a user stop.
  const tokenBudget = firstCap(input.tokenBudget, agent.spec.tokenBudget, deps.config.tokenBudget);
  // The money cap (§4) resolves the same way, widest last. A billing check at
  // pickup may still lower it.
  let costBudget = firstCap(input.costBudgetMicros, agent.spec.costBudgetMicros, deps.config.costBudgetMicros);
  // The run's own step cap, lowered by a billing check the same way.
  let runMaxSteps = input.maxSteps ?? 0;

  // A segmentTimeoutMs bounds the segment in wall time: past it everything
  // tears down as for a stop, and the run ends FAILED ('timeout') rather than
  // holding the worker.
  // A shutdown ends the segment as a stop does, but it is not a stop: the
  // policy hands the job back (see executeWithPolicy).
  let shutdown = false;
  const onShutdown = () => { shutdown = true; abort.abort(); };
  if (input.signal?.aborted) onShutdown();
  else input.signal?.addEventListener('abort', onShutdown, { once: true });
  let segmentTimedOut = false;
  const segmentTimer = deps.config.segmentTimeoutMs > 0
    ? setTimeout(() => { segmentTimedOut = true; abort.abort(); }, deps.config.segmentTimeoutMs)
    : undefined;

  // Provider-specific options (§3.1): spec default <- execute input,
  // shallow per-provider namespace; the execute input wins.
  // Three levels, widest first: runtime config → agent spec → this run.
  // Each wins over the one before it, per provider namespace (§3.1).
  const providerOptions = mergeProviderOptions(
    mergeProviderOptions(deps.config.providerOptions, agent.spec.providerOptions),
    input.providerOptions,
  );

  // Two ways a run ends early, one behavior — everything tears down at once:
  //   1. the state key reads CANCELLED: the user pressed stop (§2.1);
  //   2. the run id has moved on: the user pressed stop and then sent another
  //      message, which put RUNNING back over CANCELLED before this poll could
  //      read it. The state key lies in that window; the run id never does.
  // The segment's run stream, open from pickup (see SegmentStream), and how
  // it ends: set where the segment's outcome is known, or worked out in the
  // finally below from how it stopped.
  let seg: SegmentStream | null = null;
  let segEnd: StreamEnd | undefined;
  let failure: unknown;

  // The segment's steering (main agent only): an interrupt sent to the
  // thread cuts the model call in flight (see Steering). A run with no id
  // has no inbox, so steering is off for it.
  const steering = runId ? new Steering() : undefined;

  const controlPoll = setInterval(async () => {
    try {
      if ((await deps.kv.get(`agent:state:${threadId}`)) === 'CANCELLED' || (await stale())) {
        abort.abort();
      }
      // The key is per thread, and this segment holds the thread.
      if (steering) {
        const interrupt = await deps.kv.get(interruptKey(threadId));
        if (interrupt) steering.interrupt(interrupt);
      }
    } catch {
      // transient kv errors must never kill the poller
    }
  }, deps.config.stopPollMs);

  try {
    try {
      // At-least-once idempotency (§2.8): a job whose run already ended — or
      // was stopped — must be a no-op on redelivery. A MISSING thread is the
      // same no-op: it was deleted (§3.2) and must never be resurrected.
      // A newer run already owns this thread: this job has nothing to do, and
      // must not touch state on the live run's behalf (§2.1).
      // Its own record is closed, so it does not count as in flight for ever.
      if (await stale()) {
        await closeIfOpen(deps, runId, 'replaced');
        return 'stale';
      }

      const durable = await deps.storage.threads.get(threadId);
      if (!durable) {
        await closeIfOpen(deps, runId, 'orphaned');
        return 'executed';
      }
      if (isTerminal(durable.state)) {
        // A stop ended this run before any worker got to it, or while a worker
        // was between segments; or the run ended and its settle never landed.
        // Whoever holds the lock settles it, once.
        await settleEndedRun(deps, agent, threadId, runId);
        return 'executed';
      }

      // A poke only matters to a parked run. A queued run's dispatch or retry
      // takes the inbox itself, and so does the worker on a running one.
      if (input.kind === 'wake' && durable.state !== 'WAITING_FOR_INPUT') return 'executed';
      // A wake that can change nothing for the parked run ends here: no
      // billing check, no segment, no "parked" end.
      if (input.kind === 'wake' && !(await wakeCanAct(deps, threadId))) return 'executed';

      // A wait has a ceiling (§2.8): a job picked up long past it fails with
      // the reason, instead of doing work nobody is waiting for any more.
      if (deps.config.maxQueueWaitMs > 0 && input.enqueuedAt) {
        const waited = Date.now() - input.enqueuedAt;
        if (waited > deps.config.maxQueueWaitMs) {
          const reason =
            `the run waited ${Math.round(waited / 1000)}s in the queue, past the ${Math.round(deps.config.maxQueueWaitMs / 1000)}s limit`;
          ((deps.log ?? console) as { warn?: (m: string, ...r: unknown[]) => void }).warn?.(
            'run queued too long; failing it', { threadId, runId, waited },
          );
          if (durable.state === 'WAITING_FOR_INPUT') await closeOpenParks(deps, threadId).catch(() => undefined);
          await failRun(deps, agent, threadId, runId, reason);
          return 'executed';
        }
      }

      // Billing at pickup (§4): the dispatch check ran before the wait; the
      // balance may have moved since. A refusal here fails the run with the
      // reason; a lowered cap applies to this segment.
      if (deps.config.billingPreCheck && runId) {
        const budget = { costBudgetMicros: costBudget ?? 0, maxSteps: runMaxSteps };
        const check = await deps.config.billingPreCheck({
          threadId, runId, state: input.state ?? {}, stage: 'pickup', budget,
          publishEvent: (type, payload, options) => publishEvent(deps, threadId, type, payload, options),
        });
        if (!check.ok) {
          const error = check.error ?? 'Billing check failed';
          (deps.log ?? console).error('run refused at pickup', { threadId, runId, error });
          await publish(deps, threadId, 'RUN_REFUSED', { reason: 'billing', error, runId });
          if (durable.state === 'WAITING_FOR_INPUT') await closeOpenParks(deps, threadId).catch(() => undefined);
          await failRun(deps, agent, threadId, runId, error);
          return 'executed';
        }
        if (budget.costBudgetMicros > 0 && (!costBudget || budget.costBudgetMicros < costBudget)) {
          costBudget = budget.costBudgetMicros;
        }
        if (budget.maxSteps > 0 && (!runMaxSteps || budget.maxSteps < runMaxSteps)) {
          runMaxSteps = budget.maxSteps;
        }
      }

      // Step ceiling (§2.1): the run's own cap when it set one, the config's
      // otherwise, and never above the config's.
      const maxSteps = runMaxSteps > 0 && runMaxSteps < deps.config.maxSteps ? runMaxSteps : deps.config.maxSteps;

      const resume: ResumeInfo = {
        agent: agent.name,
        model: input.model,
        ...(input.maxSteps ? { maxSteps: input.maxSteps } : {}),
        ...(input.dispatchedAt ? { dispatchedAt: input.dispatchedAt } : {}),
        ...(runId ? { runId } : {}),
        ...(input.tokenBudget !== undefined ? { tokenBudget: input.tokenBudget } : {}),
        ...(input.costBudgetMicros !== undefined
          ? { costBudgetMicros: input.costBudgetMicros }
          : {}),
        ...(providerOptions ? { providerOptions } : {}),
        // Carried so the resumed segment scopes its storage the same way this
        // one does (§2.10).
        ...(input.state ? { state: input.state } : {}),
      };

      // One ledger for the whole run: a nested run's spend counts against the
      // same caps the main agent is checked against (§2.7), and it starts from
      // what the run spent before a park or a retry, so no segment gets a
      // fresh budget.
      // A session's spend is booked on the main run (see session.ts), so its
      // caps count the main run's spend and every other session's too.
      let link = await loadSessionLink(deps, threadId);
      if (link && link.runId !== runId) link = null;
      const billingRunId = link ? link.billingRunId : runId;
      const ledger = link
        ? await seedRunLedger(deps, link.billingThreadId, link.billingRunId)
        : await seedRunLedger(deps, threadId, runId);
      if (link) ledger.billTo = { threadId: link.billingThreadId, agentId: runId!, agentName: link.name };

      // Pickup (§2.8): the run has a worker now. A QUEUED thread becomes
      // RUNNING on every home, its record takes the moment work started, and
      // the wire says so, so a client's clock measures work rather than
      // waiting. The wait itself is kept on the record: the latest dispatch's,
      // so a resume's or a retry's wait shows as its own.
      const pickedUp = new Date();
      if (runId) {
        const patch: RunPatch = {};
        if (input.enqueuedAt) patch.queuedMs = pickedUp.getTime() - input.enqueuedAt;
        if (durable.state === 'QUEUED') {
          // A stop (or a newer run) that landed since the read above wins:
          // this job has nothing to pick up (§3.4).
          if (!(await transition(deps, threadId, {
            from: ['QUEUED'], to: 'RUNNING', runId, model: input.model,
          }))) {
            return 'executed';
          }
          let startedAt = pickedUp;
          const rec = await deps.admin.runs.get(runId).catch(() => null);
          if (rec && rec.queuedMs != null) {
            startedAt = new Date(rec.startedAt); // a retry: the run started when it first ran
          } else {
            patch.startedAt = pickedUp;
          }
          patch.state = 'RUNNING';
          await deps.admin.runs.patch(runId, patch).catch(() => undefined);
          await publish(deps, threadId, 'STATE_CHANGE', { state: 'RUNNING', runId, startedAt });
          durable.state = 'RUNNING';
        } else if (patch.queuedMs !== undefined) {
          await deps.admin.runs.patch(runId, patch).catch(() => undefined);
        }
      }

      // From here on the segment does work, and says so on its own stream.
      seg = await openSegment(deps, threadId, runId);

      // Platform-owned toolset: HITL (§2.5) over the user's set, plus
      // view_image, which every agent has; spawnSubagent added ONLY when the
      // spec opts in (§2.7). rawTools keeps the real
      // implementations — the resolved park executes the approved tool.
      const sub = agent.spec.subagents
        ? agent.spec.subagents === true
          ? {}
          : agent.spec.subagents
        : null;
      // Parks raised during this segment wait here until the step that raised
      // them is saved (see ParkBox).
      const parks = new ParkBox();
      // Calls whose tool failed, for their live chunk (see chunkPayload).
      const toolErrors = new Map<string, string>();
      const subCtx: SubagentCtx | null = sub
        ? {
            threadId,
            depth: 0,
            model: resume.model,
            // Made per run: the cap is this run's, never shared with others.
            slots: new RunSlots(deps.config.subagentMaxConcurrent),
            ports: deps,
            sub,
            agent,
            ledger,
            resume,
            agentId: null, // spawned by the main agent
            frames: [],
            tokenBudget,
            costBudgetMicros: costBudget,
            billingRunId,
            providerOptions,
            abortSignal: abort.signal,
            fenced: () => lease.lost,
            parks,
            toolErrors,
            state: input.state,
          }
        : null;
      const agentTools = link?.tools ? keepTools(agent.args.tools ?? {}, link.tools) : (agent.args.tools ?? {});
      const spawnTool = subCtx ? spawnSubagentTool(subCtx) : null;
      const rawTools: Record<string, any> = {
        ...withDefaultTools(agentTools),
        ...(spawnTool ? { spawnSubagent: spawnTool } : {}),
      };
      // Sessions: the tools start them through their ToolRun. Once the run
      // has any, the main agent also gets manageSessions and a note in its
      // prompt.
      const sessions: SessionHost = {
        agent, runId: runId ?? '', model: input.model, link, lock: Promise.resolve(),
        ...(input.tokenBudget ? { tokenBudget: input.tokenBudget } : {}),
        ...(input.costBudgetMicros ? { costBudgetMicros: input.costBudgetMicros } : {}),
        ...(input.providerOptions ? { providerOptions: input.providerOptions } : {}),
      };
      // Any session of the thread: sessions outlive the run that started them.
      sessions.hadSessions = !!runId && (await listSessions(deps, threadId)).length > 0;
      if (sessions.hadSessions) rawTools.manageSessions = manageSessionsTool(deps, threadId, sessions, input.state);
      // A session can talk to its main thread while it works.
      if (link) rawTools.reportToMain = reportToMainTool(deps, threadId, link, hostLookup(sessions), input.state);
      // The main agent's own toolset: nothing is waiting on its parks (§2.7).
      // Every tool also sees the run's state (§2.10).
      // Every tool also sees the run's state (§2.10) and can publish its own
      // events on the thread.
      // ...and the run it is part of: its ports, its ledger, its ids.
      const toolRun: ToolRun = {
        deps, threadId, runId, agentId: null, agentName: agent.name, ledger, sessions,
        ...(billingRunId !== runId ? { billRunId: billingRunId } : {}),
        ...(spawnTool
          ? { spawnSubagent: (args: { name: string; instructions: string; model?: string }, opts: object) => spawnTool.execute!(args as any, opts as any) }
          : {}),
        ...(input.state ? { state: input.state } : {}),
      };
      const tools = withToolRun(
        withRunState(
          withPublishEvent(
            deps,
            threadId,
            withHitl(deps, threadId, rawTools, { resume, agentId: null, frames: [], parks, toolErrors }),
          ),
          input.state ?? {},
        ),
        toolRun,
      );

      // Takes the inbox into the history (main agent only), and marks the
      // interrupt it read as done with. A run with no id has no inbox.
      const takeCtx: TakeContext | null = runId
        ? { runId, rawTools, signal: abort.signal, state: input.state ?? {}, toolRun }
        : null;
      const take = async () => {
        if (!takeCtx) return [];
        const nonce = await deps.kv.get(interruptKey(threadId));
        const taken = await takeInbox(deps, threadId, takeCtx);
        if (nonce) await deps.kv.delIfValue(interruptKey(threadId), nonce);
        // A steer whose message this take got may have set its key just
        // after the read above. With no interrupt message left waiting, that
        // key would only cut the next call for nothing. Best-effort: a cut
        // with nothing to take only costs a step.
        if (taken.length > 0) {
          await dropInterrupt(deps, threadId).catch((err) => {
            ((deps.log ?? console) as { warn?: (m: string, ...r: unknown[]) => void }).warn?.(
              'left-over interrupt not cleared after a take', { thread: threadId, err },
            );
          });
        }
        steering?.markTaken(nonce);
        return taken;
      };

      // §2.5 resume: a WAITING thread at segment start is either the /respond
      // continuation or a redelivery of the original job while still parked.
      if (durable?.state === 'WAITING_FOR_INPUT') {
        // Every approval still open, not just the latest: one parent step can
        // park several nested runs at once (§2.7).
        let open = await loadOpenHitls(deps, threadId);
        // A steer that let go of every park and died before the resume left
        // no open park: the message that did it still waits, so the run goes
        // on. Anything else is WAITING without a pending request, which
        // cannot be continued: fail into the §2.8 policy rather than
        // corrupting the conversation.
        if (open.length === 0 && !(takeCtx && (await messageWaiting(deps, threadId)))) {
          throw new Error(`Thread ${threadId} is WAITING_FOR_INPUT without a pending INPUT_REQUIRED`);
        }
        // A user message may let the run go on without the parks it waits on:
        // detached, or skipped for an interrupt.
        if (takeCtx) open = await steerParked(deps, threadId, takeCtx.runId, open);
        const resumed = await resumePendingHitl(
          deps, threadId, open, rawTools, subCtx, abort.signal, input.state ?? {}, runId, toolRun,
        );
        if (!resumed) {
          // Still parked, or parked again one level down while unwinding: the
          // new park's step is saved by now, so it is written here.
          await commitParks(deps, parks);
          await releaseRunSandbox(deps, threadId, runId, true);
          segEnd = { type: 'RUN_FINISHED', status: 'parked' };
          return 'executed';
        }
      }

      const userArgs = agent.args as Record<string, any>;

      // What waits in the inbox goes in before the prompt is built: messages
      // sent while the run was queued or parked, and detached parks' results.
      // A settled run has nothing more to say.
      if (takeCtx) {
        const rec = await deps.admin.runs.get(takeCtx.runId).catch(() => null);
        if (!rec?.settledAt) await take();
      }

      // A retry after the run's last step was already saved (§2.8): the worker
      // died between that step and the end of the run. The answer is in the
      // history, so the run is finalized from it rather than asking the model
      // again, which would answer twice. The same when the run already settled.
      let loop: LoopOutcome;
      const earlier = await finishedEarlier(deps, threadId, runId);
      if (earlier.done) {
        // The Logger port only promises `error`; this is not one.
        ((deps.log ?? console) as { info?: (m: string, ...r: unknown[]) => void }).info?.(
          'run already made its last step; finalized without calling the model again', { threadId, runId },
        );
        loop = {
          text: earlier.text, finishReason: 'stop',
          attribution: { inputTokens: 0, cachedInputTokens: 0, outputTokens: 0, totalTokens: 0 },
          tokensUsed: 0, parked: false, aborted: false, interrupted: false, steps: 0, costExhausted: false, tokenExhausted: false,
        };
      } else {
        const model = deps.resolveModel(input.model);
        // Compacts (§2.6; the budget uses the resolved model's contextWindow,
        // §3.3) and runs the loop. `force` compacts whatever the estimate
        // says; `steps` is how many steps are left.
        const progress: { steps: number; attribution?: TokenAttribution } = { steps: 0 };
        // Compacts the stored history (§2.6) and builds the prompt from it,
        // with its size.
        const compact = async (opts: { force?: boolean; due?: boolean }) => {
          const history = await compactContext(deps, threadId, input.model, {
            runId,
            abortSignal: abort.signal,
            ledger,
            ...opts,
          });
          // Prompt caching (§2.6): stamp the stable prefix once — appended step
          // messages extend the prompt without invalidating the breakpoints.
          let messages = repairDanglingToolCalls(promptMessages(history) as any[]);
          if (deps.config.promptCaching) {
            messages = markPromptCaching(messages);
          }
          return { messages, tokens: historyTokens(history) };
        };
        const { line, tail } = compactionLine(deps, input.model);
        // The check before the run ends on a final answer, shared by both
        // tries below so they count its notes together.
        const finishCheck = typeof userArgs.beforeFinish === 'function'
          ? new FinishCheck(userArgs.beforeFinish, userArgs.maxFinishChecks, () => countFinishNotes(deps, threadId, runId))
          : undefined;
        const compactAndRun = async (force: boolean, steps: number) => {
          const { messages, tokens } = await compact({ force });

          progress.steps = 0;
          return runLoop(
            deps,
            agent,
            threadId,
            {
              agentId: null, // the main agent's stream (§2.7)
              runId,
              kind: agent.kind,
              model: model.instance(),
              messages,
              tools,
              maxSteps: steps,
              abortSignal: abort.signal,
              providerOptions,
              tokenBudget,
              // A session runs with the kit's session prompt before its own.
              systemFn: link ? sessionSystemFn(userArgs) : userArgs.systemFn,
              prepareStep: runId ? withSessionNote(deps, threadId, sessions, userArgs.prepareStep) : userArgs.prepareStep,
              state: input.state ?? {},
              costBudgetMicros: costBudget,
              billingRunId,
              modelKey: input.model,
              modelId: wireId(model, input.model),
              agentName: agent.name,
              ...(finishCheck ? { finishCheck } : {}),
              cacheSystemPrompt: deps.config.promptCaching,
              fenced: () => lease.lost,
              commitParks: () => commitParks(deps, parks),
              ...(takeCtx ? { takeInbox: take, steering } : {}),
              dropParks: () => void parks.take(),
              // One canonical path for every client: durable log + live Pub/Sub
              // (§2.1, §2.2), with token deltas merged (see ChunkBatcher).
              publishChunk: async (chunk) => {
                await publish(deps, threadId, 'CHUNK', chunk);
              },
              toolErrors,
              onChunk: async (chunk) => {
                userArgs.onChunk?.({ chunk }); // the user callback sees every raw chunk
              },
              progress,
              // The same check between steps, so one long run cannot grow past
              // the window as its tool results pile up.
              compaction: { tokens, line, tail, compact: () => compact({ due: true }) },
            },
            ledger,
          );
        };
        try {
          loop = await compactAndRun(false, maxSteps);
        } catch (err) {
          // The provider refused the prompt as too long: the estimate missed.
          // Compact now and go on from the steps already saved, once.
          if (!isContextOverflow(err) || lease.lost || abort.signal.aborted) throw err;
          ((deps.log ?? console) as { warn?: (m: string, ...r: unknown[]) => void }).warn?.(
            'prompt too long for the model; compacting and retrying', {
              threadId, runId, err: err instanceof Error ? err.message : String(err),
            });
          const done = progress.steps;
          const spent = progress.attribution;
          const retried = await compactAndRun(true, Math.max(1, maxSteps - done));
          // The segment is both tries: their steps and their tokens.
          loop = {
            ...retried,
            steps: retried.steps + done,
            attribution: {
              inputTokens: retried.attribution.inputTokens + (spent?.inputTokens ?? 0),
              cachedInputTokens: retried.attribution.cachedInputTokens + (spent?.cachedInputTokens ?? 0),
              outputTokens: retried.attribution.outputTokens + (spent?.outputTokens ?? 0),
              totalTokens: retried.attribution.totalTokens + (spent?.totalTokens ?? 0),
            },
          };
        }

        // A lost lock aborts the run the way a stop does, but it is not a stop:
        // another worker may own the thread now, so nothing below may write.
        if (lease.lost) return 'lock-lost';
        // Nor is a shutdown: every finished step is saved, and the job comes
        // back to carry on from the last one.
        if (shutdown) throw new Error('the worker shut down mid-run');
        // The stream ended with no finish and no error: the step was not
        // completed, so it goes to the retry policy rather than finalizing.
        if (loop.interrupted) throw new Error(`step ${loop.steps + 1} ended without a finish`);
      }

      const { attribution, parked } = loop;
      const tokensUsed = ledger.tokensUsed;
      const lastText = loop.text;
      const lastFinishReason = loop.finishReason;

      if (parked) {
        // The segment ends holding the park. Every call it made was already
        // recorded and priced as it happened (§4), so there is nothing left to
        // bill here. NO state flip: WAITING_FOR_INPUT (or CANCELLED if the user
        // stopped meanwhile) stands.
        if (runId) {
          await deps.admin.runs
            .increment(runId, deltasOf(loop.steps, attribution))
            .catch(() => undefined); // operational history must not fail a parked run
        }
        // A park can wait for hours; a run's sandbox is not held for it.
        await releaseRunSandbox(deps, threadId, runId, true);
        segEnd = { type: 'RUN_FINISHED', status: 'parked' };
        return 'executed';
      }

      // The segment's own deadline ended it: not a stop, a failure that says
      // so.
      const stopReason: FinalizeInput['stopReason'] = segmentTimedOut
        ? 'timeout'
        : abort.signal.aborted
        ? 'cancelled'
        : loop.costExhausted
          ? 'cost_budget' // the money cap (§4)
          : loop.tokenExhausted
            ? 'token_budget'
            : lastFinishReason === 'tool-calls'
              ? 'max_steps' // step ceiling hit (§2.1)
              : 'completed';

      let state: ExecutionState = segmentTimedOut ? 'FAILED' : abort.signal.aborted ? 'CANCELLED' : 'COMPLETED';
      let error: string | undefined = segmentTimedOut
        ? `the run ran longer than ${deps.config.segmentTimeoutMs}ms and was stopped`
        : undefined;
      if (segmentTimedOut) {
        (deps.log ?? console).error('segment timed out', { threadId, runId, steps: loop.steps });
      }
      // The caller settles BEFORE the terminal state lands (§5.6): what the run
      // produced is committed by the time any client sees it end. A settle
      // failure is a run failure. A stop reaches the hook with `cancelled`
      // set. The whole run's bill, read back from the rows the loop wrote
      // (§4): every segment and every nested run, priced and grouped into
      // lines, so a settle hook charges in one pass without keeping its own
      // tally. Read once, handed to both hooks; a failed read is reported,
      // not hidden.
      const bill = await runBill(deps, threadId, runId);
      const info = (): RunFinishInfo => ({
        threadId, ...(runId ? { runId } : {}), state, stopReason,
        cancelled: state === 'CANCELLED', ...(error ? { error } : {}),
        tokensUsed, attribution, steps: loop.steps,
        usage: bill.usage, ...(bill.error !== undefined ? { usageError: bill.error } : {}),
        ...(input.state ? { runState: input.state } : {}),
      });
      const settled = await settleRun(deps, agent, info());
      if (settled.error !== undefined && state !== 'CANCELLED') {
        state = 'FAILED';
        error = settled.error instanceof Error ? settled.error.message : String(settled.error);
      }
      await finalize(deps, agent, threadId, {
        state,
        stopReason,
        tokensUsed,
        attribution,
        oneShotText: agent.kind === 'generate-text' && !segmentTimedOut ? lastText : undefined,
        runId,
        steps: loop.steps,
        ...(error ? { error } : {}),
      });
      await releaseRunSandbox(deps, threadId, runId, false);
      segEnd = state === 'FAILED'
        ? { type: 'RUN_ERROR', status: 'error', error: error ?? 'the run failed' }
        : {
            type: 'RUN_FINISHED',
            status: state === 'CANCELLED' ? 'stopped' : 'finished',
            usage: {
              inputTokens: bill.usage.inputTokens,
              cachedInputTokens: bill.usage.cachedInputTokens,
              outputTokens: bill.usage.outputTokens,
              totalTokens: bill.usage.totalTokens,
            },
            ...(bill.usage.costs?.length
              ? { costs: bill.usage.costs.map((c) => ({ currency: c.currency, micros: c.costMicros })) }
              : {}),
            ...(lastFinishReason ? { finishReason: lastFinishReason } : {}),
            ...(seg?.oneShotText !== undefined ? { text: seg.oneShotText } : {}),
          };
      await callOnFinish(deps, agent, info());

      return 'executed';
    } catch (err) {
      failure = err;
      // Whatever failed after the lease was lost is that loss showing through
      // (an aborted call, a fenced write): the job comes back, it is not a
      // failed attempt.
      if (lease.lost || err instanceof RunLockLostError) return 'lock-lost';
      throw err;
    }
  } finally {
    clearInterval(controlPoll);
    clearTimeout(segmentTimer);
    input.signal?.removeEventListener('abort', onShutdown);
    // The stream closes before the lock goes, so the next segment's stream
    // never starts while this one is still open.
    if (seg && !seg.closed) {
      await seg.close(
        segEnd ??
          (lease.lost || failure instanceof RunLockLostError
            ? { type: 'RUN_ERROR', status: 'lost', error: 'the worker lost the run lock' }
            : shutdown
              ? { type: 'RUN_ERROR', status: 'lost', error: 'the worker shut down mid-run' }
              : {
                  type: 'RUN_ERROR',
                  status: 'error',
                  error: failure instanceof Error ? failure.message : failure !== undefined ? String(failure) : 'the segment ended',
                }),
      );
    }
    // Release — success, failure, or stop — only while the lock is still this
    // worker's. One another worker took after this one's lapsed is theirs.
    await lease.release();
  }
}

export interface FinalizeInput {
  state: ExecutionState;
  /** Why the run ended. 'failed' for a failure; 'replaced', 'orphaned' and
   *  'deleted' close a record that can never be worked on again. */
  stopReason:
    | 'completed' | 'token_budget' | 'cost_budget' | 'max_steps' | 'cancelled'
    | 'failed' | 'timeout' | 'replaced' | 'orphaned' | 'deleted';
  tokensUsed: number;
  attribution: TokenAttribution;
  /** generate-text flavor only: publish the final text as one TEXT_RESULT. */
  oneShotText?: string;
  /** The run this finalize speaks for (§2.1). State is written only while
   *  that run is still the thread's current one. */
  runId?: string;
  /** Loop iterations this segment completed (§2.9). */
  steps?: number;
  /** Why it failed, when it did (§2.9). */
  error?: string;
}

/** Finalize a finished run (§5.6): attribute the segment's total tokens
 *  (input + cached + output, §4), then flip state on both homes and publish.
 *  Message persistence already happened per step inside the loop — finalize
 *  never touches messages.
 *
 *  A budget break is NOT a user stop: the run completes with stopReason
 *  'token_budget' and the usage it actually spent. */
export async function finalize(
  deps: RuntimePorts,
  agent: RegisteredAgent,
  threadId: string,
  f: FinalizeInput,
): Promise<void> {
  // Nothing to bill here: every model call recorded and priced its own row as
  // it happened, inside the loop (§4). Even a run that was replaced part-way
  // through has already had its calls written.
  //
  // The thread moves only while it is still this run's and still RUNNING
  // (§3.4). A stop that got there first has already written CANCELLED and
  // said so; a newer run owns the thread. Either way this finish loses and
  // stays silent: publishing it would land on top of the stop, or wedge the
  // newer run (§2.1).
  const won = await transition(deps, threadId, { from: ['RUNNING'], to: f.state, runId: f.runId });
  // The run's record closes either way (§2.9): the segment's steps and tokens
  // are real. Additive: a run that parked and resumed finalises once, but its
  // steps and tokens accrued over several segments. A stop already recorded
  // on it is kept (closeRunRecord never undoes one).
  const endedAt = f.runId ? await closeRunRecord(deps, f.runId, f) : new Date();
  if (!won) return;

  if (f.oneShotText !== undefined) {
    // One-shot flavor: no CHUNK stream — publish the final text as one event
    await publish(deps, threadId, 'TEXT_RESULT', { text: f.oneShotText });
  }

  // The run's identity and end time ride the terminal event, so a client
  // closes the right timer without reading the run record back.
  await publish(deps, threadId, 'STATE_CHANGE', {
    state: f.state,
    stopReason: f.stopReason,
    tokensUsed: f.tokensUsed,
    usage: f.attribution,
    endedAt,
    ...(f.runId ? { runId: f.runId } : {}),
    ...(f.error ? { error: f.error } : {}),
  });
}

/** Fail a run the queue gave up on (§2.8), when it is still the thread's
 *  current run and the thread is still waiting on it. False when the run had
 *  already moved on. Runs under the run lock like every other terminal write. */
export async function failLostRun(
  deps: RuntimePorts,
  agent: RegisteredAgent,
  threadId: string,
  runId: string | undefined,
  reason: string,
): Promise<boolean> {
  if (!runId) return false;
  if ((await deps.kv.get(runIdKey(threadId))) !== runId) return false;
  const thread = await deps.storage.threads.get(threadId);
  if (!thread || !ACTIVE_STATES.includes(thread.state)) return false;
  const lease = await Lease.acquire(deps, threadId, runId, undefined);
  if (!lease) return false; // a worker still holds it; the run is not lost
  lease.keep(); // the settle hook in failRun can be slow
  try {
    if (thread.state === 'WAITING_FOR_INPUT') await closeOpenParks(deps, threadId).catch(() => undefined);
    await failRun(deps, agent, threadId, runId, reason);
    // The dead worker never closed its segment's stream: a reader waiting
    // on it stops here.
    await closeLostSegment(deps, threadId, runId, reason);
    return true;
  } finally {
    await lease.release();
  }
}

/** A lock conflict (§2.8). The lock names the run and the delivery that hold
 *  it (§3.4), so a conflict can say which of these it is:
 *
 *  - the same job, delivered twice by the queue (same run, same dispatch): a
 *    duplicate of work already running. Drop it.
 *  - a park's answer or its expiry (§2.5) for the same run: never waits for
 *    the lock. The holder takes it from here (see `dropResumeForHolder`).
 *  - another delivery of the same run — a retry — arriving while the current
 *    holder winds down. It has work to do once the lock clears, so it comes
 *    back. Dropping it would leave the thread RUNNING with nobody on it.
 *  - an OLDER run that has not finished tearing down: this job never ran.
 *    Dropping it strands the message the user just sent, so it comes back.
 *
 *  Because the lock is renewed while its holder runs, a held lock means a
 *  live worker, and waiting for it is right. The job comes back with a
 *  growing delay until it has waited at least one lease and used its
 *  attempts; only then is the lock taken to be wedged and the run FAILED. */
async function redriveOnLockConflict(
  deps: RuntimePorts,
  agent: RegisteredAgent,
  input: ExecuteInput,
  maxAttempts: number,
): Promise<void> {
  if (!input.runId) return; // legacy dispatch, no identity — old drop behavior
  const log = deps.log ?? console;
  const holderValue = await deps.kv.get(runLockKey(input.threadId));
  const held = holderValue !== null && holderValue !== undefined;
  const holder = parseLockValue(holderValue);
  const durable = await deps.storage.threads.get(input.threadId);
  if (held && holder.runId !== input.runId && durable && isTerminal(durable.state)) {
    // The thread has ended: this job has nothing left to do, whoever holds
    // the lock. Redriving it would only fail the ended run again.
    return;
  }
  if (held && holder.runId === input.runId) {
    if (holder.dispatchId !== null && holder.dispatchId === input.dispatchId) return; // the same job, twice
    if (isParkDelivery(input.kind) && durable && !isTerminal(durable.state)) {
      return dropResumeForHolder(deps, agent, input, durable.state);
    }
    if (!durable || durable.state === 'WAITING_FOR_INPUT') {
      // fall through to the redrive below
    } else if (isTerminal(durable.state)) {
      // The run ended under a held lock. When its settle has not run, this
      // job is the last chance to settle it, so it comes back once the lock
      // has surely cleared.
      const rec = await deps.admin.runs.get(input.runId).catch(() => null);
      if (rec && !rec.settledAt) {
        ((log as { info?: (m: string, ...r: unknown[]) => void }).info)?.(
          'run ended under a held lock and is not settled; settle retried once the lock clears',
          { threadId: input.threadId, runId: input.runId },
        );
        await enqueueJob(deps, jobOf(agent, input, 'redrive'), {
          delaySeconds: deps.config.runLockLeaseSeconds, key: `settle:${input.runId}`, priority: PRIORITY_LOW,
        }).catch((err) => {
          if (!(err instanceof DuplicateJobError)) throw err; // once per run
        });
      }
      return;
    } else if (holder.dispatchId === null || !input.dispatchId) {
      // A lock or a job from before dispatch ids: the two deliveries cannot be
      // told apart, so the old rule stands — a duplicate of a running segment.
      return;
    }
    // Otherwise: another delivery of this run, waiting on the current holder.
  }
  if ((await deps.kv.get(runIdKey(input.threadId))) !== input.runId) return; // already replaced

  const scope = counterScope(input.threadId, input.runId);
  const tries = await deps.kv.incrWithExpiry(redriveKey(scope), COUNTER_TTL_SECONDS);
  const { delaySeconds, waitedSeconds } = redriveDelay(deps, tries);
  if (tries <= maxAttempts || waitedSeconds < deps.config.runLockLeaseSeconds) {
    return enqueueJob(deps, jobOf(agent, input, 'redrive'), { delaySeconds });
  }

  await deps.kv.del(redriveKey(scope));
  await failRun(deps, agent, input.threadId, input.runId, 'the run lock never cleared');
}

/** A job that brings a parked run something: a park's answer (resume), its
 *  deadline (expiry), or a poke for its inbox (wake). None of them waits for
 *  the run lock: the holder takes it from here. */
function isParkDelivery(kind: JobKind | undefined): boolean {
  return kind === 'resume' || kind === 'expiry' || kind === 'wake';
}

/** A park's answer or deadline (a resume or an expiry job), or a poke, that
 *  finds its own run holding the lock (§2.5). It never waits for the lock, so it can never
 *  run out of tries and fail a live run:
 *
 *  - The thread is RUNNING (or QUEUED): the park was already resumed by the
 *    delivery that holds the lock, with every answer. Answers live in the
 *    kv, not on the job, so nothing is left for this one.
 *  - The thread is WAITING: the holder is the parking segment winding down,
 *    or another resume. Either way it looks at the parks again once it has
 *    let go of the lock (`resumeIfReady`), and resumes them if they are all
 *    settled by then.
 *
 *  On a WAITING thread, a holder that never takes that look could miss the
 *  park: one that dies first, one that loses its lock, or a segment run
 *  outside `executeWithPolicy`. So one delayed check comes back after a
 *  lease, by when a dead holder's lock has lapsed. If a live holder still has
 *  it, the check is dropped the same way and arms the next one. A burst of
 *  these resumes arms one check (`resumeCheckKey`). A RUNNING thread arms
 *  none: there is nothing left to pick up, and reclaim already covers a
 *  holder that dies. */
async function dropResumeForHolder(
  deps: RuntimePorts,
  agent: RegisteredAgent,
  input: ExecuteInput,
  state: ExecutionState,
): Promise<void> {
  const log = deps.log ?? console;
  ((log as { info?: (m: string, ...r: unknown[]) => void }).info)?.(
    "resume dropped: this run's own worker holds the lock and takes it from here",
    { threadId: input.threadId, runId: input.runId, kind: input.kind, state },
  );
  if (state !== 'WAITING_FOR_INPUT') return;
  // The flag lasts most of a lease, so a burst arms one check. The check comes
  // at least a second after the flag is gone, so it can always arm the next
  // one, however short the lease.
  const { flagSeconds, delaySeconds } = resumeCheckTimes(deps.config.runLockLeaseSeconds);
  try {
    const armed = await deps.kv.set(resumeCheckKey(input.runId!), '1', { exSeconds: flagSeconds, onlyIfNotExists: true });
    if (!armed) return;
    // Housekeeping, like a park's expiry: its delay is not time spent waiting
    // in line, so it must not count against maxQueueWaitMs.
    const { enqueuedAt: _, ...check } = jobOf(agent, input, 'resume');
    try {
      await enqueueJob(deps, check, { delaySeconds, priority: PRIORITY_LOW });
    } catch (err) {
      await deps.kv.del(resumeCheckKey(input.runId!)).catch(() => undefined);
      throw err;
    }
  } catch (err) {
    // The check is a backup: failing to arm it must not fail or retry this
    // job. The holder's look, the park's expiry and reclaim remain.
    ((log as { warn?: (m: string, ...r: unknown[]) => void }).warn ?? log.error).call(log, 'delayed resume check not armed', {
      threadId: input.threadId, runId: input.runId, err: String(err),
    });
  }
}

/** How long the resume-check flag lives, and how long the check waits: the
 *  flag lasts three quarters of a lease, the check comes a lease later, and
 *  always at least a second after the flag is gone. */
function resumeCheckTimes(leaseSeconds: number) {
  const flagSeconds = Math.max(1, Math.floor((leaseSeconds * 3) / 4));
  return { flagSeconds, delaySeconds: Math.max(leaseSeconds, flagSeconds + 1) };
}

/** Runs `resumeIfReady` once a segment no longer holds the lock. It is
 *  best-effort: if it fails, the segment still ran, and the delayed check,
 *  the park's expiry or reclaim picks the park up. It never throws, so it
 *  can never reach the retry path. */
async function lookAfterLock(deps: RuntimePorts, agent: RegisteredAgent, input: ExecuteInput): Promise<void> {
  const log = deps.log ?? console;
  const warn = ((log as { warn?: (m: string, ...r: unknown[]) => void }).warn ?? log.error).bind(log);
  await resumeIfReady(deps, agent, input).catch((err) => {
    warn('look after the lock failed; a later check picks the park up', {
      threadId: input.threadId, runId: input.runId, err: String(err),
    });
  });
  await inboxLook(deps, agent, input).catch((err) => {
    warn('inbox look after the lock failed; a later look or poke picks it up', {
      threadId: input.threadId, runId: input.runId, err: String(err),
    });
  });
}

/** The inbox's half of the look after the lock: a message that came after
 *  the run's last take must still be answered. What happens depends on where
 *  the thread is now:
 *
 *  - QUEUED or RUNNING: a dispatch, a retry or the lock's holder takes it.
 *  - WAITING on this run: a poke, when a message lets the run go on without
 *    its parks (see steerDecision). Only then, so a look never pokes for
 *    ever.
 *  - COMPLETED: a new run starts from the inbox when a message waits, or
 *    when only park results wait and `detachedResults` is 'wake'.
 *  - CANCELLED or FAILED: the waiting messages are unqueued. Park results
 *    stay for the next run. */
async function inboxLook(deps: RuntimePorts, agent: RegisteredAgent, input: ExecuteInput): Promise<void> {
  const { threadId } = input;
  // A run with no id has no inbox: steering is off for it.
  if (!input.runId) return;
  const hint = await deps.kv.get(inboxKey(threadId));
  if (hint === null) return;
  const thread = await deps.storage.threads.get(threadId);
  if (!thread) return;
  const pending = await loadInbox(deps, threadId);
  if (pending.length === 0) {
    await deps.kv.delIfValue(inboxKey(threadId), hint);
    return;
  }
  const current = await currentRunId(deps, threadId);
  const items = await unclaimed(deps, pending, current);
  if (items.length === 0) return;
  switch (thread.state) {
    case 'WAITING_FOR_INPUT': {
      // Only this job's own run: an older job's look leaves a newer run alone.
      if (current !== input.runId) return;
      const open = await loadOpenHitls(deps, threadId);
      const readiness = await Promise.all(open.map((p) => verdictReady(deps, p)));
      if (steerDecision(open, readiness, items).act) await poke(deps, threadId, current, agent.name);
      return;
    }
    case 'COMPLETED': {
      const messages = items.some((i) => i.kind === 'message');
      if (!messages && deps.config.detachedResults !== 'wake') return;
      await runFromInbox(deps, agent, input);
      return;
    }
    case 'CANCELLED':
      await unqueueMessages(deps, threadId, 'stopped');
      return;
    case 'FAILED':
      await unqueueMessages(deps, threadId, 'failed');
      return;
    default:
      return; // QUEUED, RUNNING: a dispatch, a retry or the holder takes it
  }
}

/** The items nobody holds. One the current run claimed and never marked
 *  done (it died part way) is that run's to take again; starting a new run
 *  for it would start one for ever. One an older run claimed is free again
 *  (see staleClaim): a new run can take it. */
async function unclaimed(deps: RuntimePorts, items: InboxItem[], current: string | undefined): Promise<InboxItem[]> {
  const out: InboxItem[] = [];
  for (const it of items) {
    const held = await deps.kv.get(inboxClaimKey(it.id));
    if (held === null || staleClaim(held, '', current)) out.push(it);
  }
  return out;
}

/** Start a run for what waits in the inbox, with the ended run's ticket. A
 *  refusal because a run is active leaves the items for that run; any other
 *  refusal unqueues the messages with its reason. */
async function runFromInbox(deps: RuntimePorts, agent: RegisteredAgent, input: ExecuteInput): Promise<void> {
  const res = await run(deps, agent, {
    threadId: input.threadId,
    prompt: '',
    model: input.model,
    ...(input.state ? { state: input.state } : {}),
    ...(input.tokenBudget !== undefined ? { tokenBudget: input.tokenBudget } : {}),
    ...(input.costBudgetMicros !== undefined ? { costBudgetMicros: input.costBudgetMicros } : {}),
    ...(input.providerOptions ? { providerOptions: input.providerOptions } : {}),
    ...(input.maxSteps ? { maxSteps: input.maxSteps } : {}),
    ...(input.partitionKey ? { partitionKey: input.partitionKey } : {}),
  }, { fromInbox: true });
  if (res.accepted || res.reason === 'active_run') return;
  if (!res.reason) {
    (deps.log ?? console).error('run from the inbox refused with no reason; its messages are unqueued', {
      threadId: input.threadId, error: res.error,
    });
  }
  await unqueueMessages(deps, input.threadId, res.reason ?? 'failed');
}

/** A detached park's own deadline (§ detached parks): the expiry job comes
 *  for it like for any park. Its result is a timeout, queued in the inbox
 *  for the run to take; the call is not resumed. Best-effort: an error is
 *  logged, and the job goes on as usual. */
async function expireDetachedParks(deps: RuntimePorts, agent: RegisteredAgent, input: ExecuteInput): Promise<void> {
  const { threadId } = input;
  const log = deps.log ?? console;
  let parks: PendingHitl[];
  try {
    parks = await loadDetachedParks(deps, threadId);
  } catch (err) {
    log.error('detached parks not read', { threadId, err: String(err) });
    return;
  }
  for (const p of parks) {
    if (Date.now() < hitlDeadline(p, deps.config)) continue;
    try {
      // The answer key decides between a late answer and the timeout.
      const won = await deps.kv.set(hitlDetachedKey(p.toolCallId), JSON.stringify({ approved: false, timedOut: true }), {
        onlyIfNotExists: true, exSeconds: 60,
      });
      if (!won) continue; // answered in time, or already timed out
      try {
        // A session out of time is stopped, and its call runs again with
        // "timed_out", like a session that waits in the foreground.
        const h = sessionOfPark(p);
        if (h) await queueParkResult(deps, threadId, p, 'finished', true, await timeOutSession(deps, h, agentLookup(agent)));
        else await queueParkResult(deps, threadId, p, 'timed_out', false, null);
      } catch (err) {
        // The key is given back so a later answer or expiry can land the
        // result. A crash between the two writes can still lose it.
        await deps.kv.del(hitlDetachedKey(p.toolCallId)).catch(() => {});
        log.error('detached park not timed out; trying again in a minute', {
          threadId, toolCallId: p.toolCallId, err: String(err),
        });
        // Nothing else comes for it: the expiry is queued again.
        await enqueueJob(deps, jobOf(agent, input, 'expiry'), {
          delaySeconds: 60, key: expiryJobKey(p.toolCallId), priority: PRIORITY_LOW,
        }).catch((e) => {
          if (!(e instanceof DuplicateJobError)) throw e;
        });
      }
    } catch (err) {
      log.error('detached park not timed out', { threadId, toolCallId: p.toolCallId, err: String(err) });
    }
  }
}

/** Let a parked run go of the parks a waiting message lets it skip: the
 *  ones that can be detached are, and an interrupt closes the rest. Their
 *  calls then have results, so the open parks are read again.
 *
 *  Each park is claimed first, with a steer marker in its answer's key. An
 *  answer that got there first wins: the park is settled the usual way. A
 *  marker found on a park still open was left by a segment that died part
 *  way: its action is done again. */
async function steerParked(
  deps: RuntimePorts, threadId: string, runId: string, open: PendingHitl[],
): Promise<PendingHitl[]> {
  let redone = false;
  for (const p of open) {
    const marker = await markerToRedo(deps, p, await verdictReady(deps, p));
    if (!marker) continue;
    if (marker === 'detach') await detachPark(deps, threadId, p, runId);
    else await skipPark(deps, threadId, p);
    redone = true;
  }
  if (redone) open = await loadOpenHitls(deps, threadId);

  if ((await deps.kv.get(inboxKey(threadId))) === null) return open;
  const inbox = await loadInbox(deps, threadId);
  const readiness = await Promise.all(open.map((p) => verdictReady(deps, p)));
  const decision = steerDecision(open, readiness, inbox);
  if (!decision.act) return open;
  for (const p of decision.detach) {
    if (await claimPark(deps, p, STEER_DETACH_MARKER)) await detachPark(deps, threadId, p, runId);
  }
  for (const p of decision.skip) {
    if (await claimPark(deps, p, STEER_SKIP_MARKER)) await skipPark(deps, threadId, p);
  }
  return loadOpenHitls(deps, threadId);
}

/** The steer marker a segment must act on again: one left on a park still
 *  open, by a segment that died before it acted. Past its deadline, a marked
 *  park times out instead, unless it was being detached and its answer is
 *  already queued as the job's result: then the detach is finished, so the
 *  model does not get both a timeout and the result. */
async function markerToRedo(
  deps: RuntimePorts, p: PendingHitl, ready: 'answered' | 'expired' | 'open',
): Promise<'detach' | 'skip' | null> {
  if (ready === 'answered') return null;
  const marker = steerMarker(await deps.kv.get(hitlKey(p.toolCallId)));
  if (!marker || ready === 'open') return marker;
  if (marker !== 'detach') return null;
  return (await deps.kv.get(hitlDetachedKey(p.toolCallId))) !== null ? marker : null;
}

/** Claim a park for a steer action. False when an answer is there first. */
async function claimPark(deps: RuntimePorts, p: PendingHitl, marker: string): Promise<boolean> {
  const remainingSec = Math.floor((hitlDeadline(p, deps.config) - Date.now()) / 1000);
  return deps.kv.set(hitlKey(p.toolCallId), marker, {
    onlyIfNotExists: true, exSeconds: Math.max(60, remainingSec),
  });
}

/** Whether a wake can change anything for a parked run: a park is detached
 *  or skipped, a marker waits to be acted on, or every park is settled. A
 *  wake that can do none of these ends before any work. */
async function wakeCanAct(deps: RuntimePorts, threadId: string): Promise<boolean> {
  const open = await loadOpenHitls(deps, threadId);
  if (open.length === 0) return true;
  const readiness = await Promise.all(open.map((p) => verdictReady(deps, p)));
  if (readiness.every((r) => r !== 'open')) return true;
  for (let i = 0; i < open.length; i++) {
    if (await markerToRedo(deps, open[i]!, readiness[i]!)) return true;
  }
  return steerDecision(open, readiness, await loadInbox(deps, threadId)).act;
}

/** Whether a steer message waits in the inbox. */
async function messageWaiting(deps: RuntimePorts, threadId: string): Promise<boolean> {
  if ((await deps.kv.get(inboxKey(threadId))) === null) return false;
  return (await loadInbox(deps, threadId)).some((i) => i.kind === 'message');
}

/** The look a segment takes after it has let go of the run lock (§2.5). A
 *  resume that met the lock while the segment held it was dropped, trusting
 *  this look (see `dropResumeForHolder`). If the thread is still parked on
 *  this run and every open park is answered or expired, a resume is queued.
 *  It reads the hot state first, so a segment that did not end parked pays
 *  one kv read. */
async function resumeIfReady(deps: RuntimePorts, agent: RegisteredAgent, input: ExecuteInput): Promise<void> {
  if (!input.runId) return;
  if ((await deps.kv.get(`agent:state:${input.threadId}`)) !== 'WAITING_FOR_INPUT') return;
  if ((await deps.kv.get(runIdKey(input.threadId))) !== input.runId) return;
  const open = await loadOpenHitls(deps, input.threadId);
  if (open.length === 0) return;
  for (const p of open) {
    if ((await verdictReady(deps, p)) === 'open') return;
  }
  const log = deps.log ?? console;
  ((log as { info?: (m: string, ...r: unknown[]) => void }).info)?.(
    'parks settled while the lock was held; resume queued',
    { threadId: input.threadId, runId: input.runId },
  );
  await enqueueJob(deps, jobOf(agent, input, 'resume'));
}

/** How long the given try waits (`runRedriveDelaySeconds`, doubled on each
 *  try, capped at the lease), and how long the tries before it waited in all. */
function redriveDelay(deps: RuntimePorts, tries: number) {
  const lease = deps.config.runLockLeaseSeconds;
  // A zero base would never grow, and never give up.
  let delaySeconds = deps.config.runRedriveDelaySeconds || 1;
  let waitedSeconds = 0;
  for (let i = 1; i < tries; i++) {
    waitedSeconds += delaySeconds;
    delaySeconds = Math.min(delaySeconds * 2, lease);
  }
  return { delaySeconds, waitedSeconds };
}

/** §2.8 failure policy: transient errors redrive through the queue; exhausted
 *  attempts finalize FAILED (hot cache + durable). A user stop is never
 *  retried, and a successful run resets the attempt counter.
 *
 *  `exec` is an injection seam for tests (default: the real execute). */
export async function executeWithPolicy(
  deps: RuntimePorts,
  agent: RegisteredAgent,
  input: ExecuteInput,
  policy?: { maxAttempts?: number },
  exec: typeof execute = execute,
): Promise<void> {
  const maxAttempts = policy?.maxAttempts ?? deps.config.runMaxAttempts;
  const scope = counterScope(input.threadId, input.runId);
  if (input.kind === 'expiry') await expireDetachedParks(deps, agent, input);
  try {
    const outcome = await exec(deps, agent, input);

    // Only a run THIS worker executed may reset the retry budget — a
    // lock-conflict no-op must never clear it while the owning worker runs (§2.8)
    if (outcome === 'executed') {
      // Both counters are cleared even if one fails, as in Go (errors.Join).
      // A wake leaves them: it only looks at a parked run, and a run that
      // waits out a retry must keep the attempts it has spent.
      const cleared: PromiseSettledResult<void>[] = input.kind === 'wake'
        ? []
        : await Promise.allSettled([deps.kv.del(attemptsKey(scope)), deps.kv.del(redriveKey(scope))]);
      // The lock is free now: pick up any answer that landed while this
      // segment held it, even if the counters were not cleared.
      await lookAfterLock(deps, agent, input);
      const failed = cleared.find((r): r is PromiseRejectedResult => r.status === 'rejected');
      if (failed) throw failed.reason;
      return;
    }

    // A newer run owns the thread: this job is a genuine no-op.
    if (outcome === 'stale') return;

    // This segment is done with the lock too, so it looks the same way: it
    // may have parked before the lock slipped.
    if (outcome === 'lock-lost') await lookAfterLock(deps, agent, input);

    await redriveOnLockConflict(deps, agent, input, maxAttempts);
  } catch (err) {
    const log = deps.log ?? console;
    // The worker was cut off: a shutdown. That is not the run's fault, so the
    // job goes back at once and the attempt is not counted.
    if (input.signal?.aborted) {
      ((log as { info?: (m: string, ...r: unknown[]) => void }).info)?.('run interrupted; requeued', {
        threadId: input.threadId, runId: input.runId, err: String(err),
      });
      await requeue(deps, agent, { ...input, signal: undefined }, 0);
      return;
    }
    // A user stop already finalized the thread — never retry a stop
    if ((await deps.kv.get(`agent:state:${input.threadId}`)) === 'CANCELLED') return;
    // A run that a newer one replaced failed after it stopped mattering: its
    // error is not the thread's, so it spends no attempt and fails nothing.
    if (input.runId && (await deps.kv.get(runIdKey(input.threadId))) !== input.runId) return;

    // An error that retrying cannot fix fails the run at once (§2.8): a bad
    // key, an unknown model, no credits. Every retry would fail the same way.
    if (isPermanentError(err)) {
      log.error('run failed; not retried, the error cannot pass', {
        threadId: input.threadId, runId: input.runId, err: String(err),
      });
      await failRun(deps, agent, input.threadId, input.runId, err instanceof Error ? err.message : String(err));
      await deps.kv.del(attemptsKey(scope));
      return;
    }

    const attempts = await deps.kv.incrWithExpiry(attemptsKey(scope), COUNTER_TTL_SECONDS);
    if (attempts < maxAttempts) {
      // A retry is the SAME run trying again (§2.1): it keeps the id, so it
      // can notice it was replaced and redrive if it finds the lock held.
      const delayMs = retryBackoffMs(deps, attempts);
      (log as { warn?: (m: string, ...r: unknown[]) => void }).warn?.('run failed; retry scheduled', {
        threadId: input.threadId, runId: input.runId, err: String(err), attempt: attempts, maxAttempts, delayMs,
      });
      await requeue(deps, agent, input, delayMs);
      return;
    }

    // Attempts exhausted: finalize FAILED on BOTH the hot cache and durable
    // truth, or subsequent runs would still treat the thread as active (§2.1)
    log.error('run failed; attempts spent', { threadId: input.threadId, runId: input.runId, err: String(err), attempts });
    await failRun(
      deps,
      agent,
      input.threadId,
      input.runId,
      err instanceof Error ? err.message : String(err),
    );
    await deps.kv.del(attemptsKey(scope));
  }
}

/** Put the same run back on the queue as a retry (§2.8). The thread reads
 *  QUEUED while it waits, so a client sees a run waiting to retry rather than
 *  one that looks like it is working. */
async function requeue(
  deps: RuntimePorts,
  agent: RegisteredAgent,
  input: ExecuteInput,
  delayMs: number,
): Promise<void> {
  if (input.runId) await markQueued(deps, input.threadId, input.runId, input.model);
  await enqueueJob(
    deps,
    jobOf(agent, input, 'retry'),
    delayMs > 0 ? { delaySeconds: Math.ceil(delayMs / 1000) } : undefined,
  );
}

/** The job that runs the same run again: a retry or a redrive. It keeps the
 *  caps the run was dispatched with — a retry that lost its money cap would be
 *  unbounded. */
function jobOf(agent: RegisteredAgent, input: ExecuteInput, kind: JobKind) {
  return {
    kind,
    threadId: input.threadId,
    runId: input.runId,
    enqueuedAt: Date.now(),
    model: input.model,
    agent: agent.name,
    tokenBudget: input.tokenBudget,
    costBudgetMicros: input.costBudgetMicros,
    providerOptions: input.providerOptions,
    state: input.state,
    ...(input.maxSteps ? { maxSteps: input.maxSteps } : {}),
    ...(input.dispatchedAt ? { dispatchedAt: input.dispatchedAt } : {}),
    ...(input.partitionKey ? { partitionKey: input.partitionKey } : {}),
  };
}

/** Move a RUNNING thread back to QUEUED for a retry, on every home, and say so
 *  on the wire. A parked thread keeps WAITING_FOR_INPUT: the park machinery
 *  reads that state. A replaced run leaves the live run's state alone. */
async function markQueued(deps: RuntimePorts, threadId: string, runId: string, model: string) {
  if ((await deps.kv.get(runIdKey(threadId))) !== runId) return;
  // Only a RUNNING thread that is still this run's (§3.4).
  if (!(await transition(deps, threadId, { from: ['RUNNING'], to: 'QUEUED', runId, model }))) return;
  await deps.admin.runs.patch(runId, { state: 'QUEUED' }).catch(() => undefined);
  await publish(deps, threadId, 'STATE_CHANGE', { state: 'QUEUED', runId, enqueuedAt: new Date() });
}

/** How long the nth retry waits (§2.8): the base doubled per attempt, capped,
 *  with up to a quarter of jitter so a fleet that failed together does not
 *  retry together. */
function retryBackoffMs(deps: RuntimePorts, attempt: number): number {
  const base = deps.config.runRetryBackoffMs;
  if (base <= 0) return 0;
  const max = deps.config.runRetryBackoffMaxMs;
  let d = base;
  for (let i = 1; i < attempt; i++) {
    d *= 2;
    if (max > 0 && d >= max) {
      d = max;
      break;
    }
  }
  if (max > 0 && d > max) d = max;
  return d + Math.floor(Math.random() * (d / 4 + 1));
}

/** The system prompt of a run that is a session: the kit's session prompt,
 *  then the agent's own (its systemFn, or its static instructions). */
function sessionSystemFn(args: Record<string, any>) {
  return async (threadId: string, state: AgentRunState): Promise<string> => {
    const own = args.systemFn ? await args.systemFn(threadId, state) : (args.instructions ?? args.system);
    const text = systemText(own);
    return text ? `${SESSION_PROMPT}\n\n${text}` : SESSION_PROMPT;
  };
}

/** A system prompt as text: a string, or the text of system messages (the
 *  AI SDK also takes a list of them). */
function systemText(system: unknown): string {
  if (typeof system === 'string') return system;
  const list = Array.isArray(system) ? system : system && typeof system === 'object' ? [system] : [];
  return list
    .map((m: any) => (typeof m?.content === 'string' ? m.content : ''))
    .filter(Boolean)
    .join('\n\n');
}
