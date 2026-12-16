import { finishSession, markSessionResumed, prepareSessionResume, type SessionResume } from './session.js';
import { writeApprovalMode } from './approval.js';
import { isApprovalMode } from './types.js';
import type { RuntimePorts, RunInput, RunResult } from '../ports/runtime.js';
import { QueueFullError, UnsupportedError } from '../ports/queue.js';
import type { RegisteredAgent } from './agent.js';
import { reclaimIfOrphaned } from './reclaim.js';
import { runIdKey, THREAD_KEY_TTL_SECONDS } from './keys.js';
import { recordStoppedRun } from './stop.js';
import { randomUUID } from 'node:crypto';
import { ACTIVE_STATES, publish, publishEvent, publishNotice, transition } from './publish.js';
import { mergeProviderOptions, type ExecutionState } from './types.js';
import { enqueueJob } from './lease.js';
import { inputContent, SESSION_REPORT } from './messages.js';
import { steer } from './steer.js';

export { userContent } from './messages.js';

/** How `run` is called from inside the platform. */
export interface RunOptions {
  /** Start a run for what waits in the thread's inbox (steer messages, park
   *  results) rather than for a new prompt: no user turn is appended at
   *  dispatch, and the run's first segment takes the inbox. */
  fromInbox?: boolean;
  /** Link a session's run record to the run that started it. */
  parentRunId?: string;
  depth?: number;
}

/** The §5.1 behavior: heal orphans → billing pre-check (§4) → persist the user
 *  message → state QUEUED (hot + durable) → enqueue on the dispatch queue
 *  (§2.8). Accepts no execution responsibility whatsoever — the queue does
 *  the rest, and the job dispatches back to THIS handle. The worker that picks
 *  the job up moves the thread to RUNNING. */
export async function run(
  deps: RuntimePorts,
  agent: RegisteredAgent,
  input: RunInput,
  opts: RunOptions = {},
): Promise<RunResult> {
  // Model resolution order (§3.1): run input → spec default → 'gpt-4o'
  let model = input.model ?? agent.spec.model ?? 'gpt-4o';
  const fromInbox = opts.fromInbox === true;
  if (fromInbox) {
    // Its turns are what waits in the inbox: it has none of its own.
    input = { ...input, prompt: '', attachments: undefined, editMessageId: undefined, ifActive: undefined };
  }

  if (input.ifActive && input.ifActive !== 'queue' && input.ifActive !== 'interrupt') {
    return {
      accepted: false, threadId: input.threadId ?? '', reason: 'bad_input',
      error: 'IfActive must be "", "queue" or "interrupt"',
    };
  }

  // Checked before a new chat gets its thread, so a bad mode leaves none.
  // Null and '' mean "not set", as in Go.
  const approvalMode = (input.approvalMode as unknown) === null || (input.approvalMode as unknown) === ''
    ? undefined
    : input.approvalMode;
  if (approvalMode !== undefined && !isApprovalMode(approvalMode)) {
    return {
      accepted: false, threadId: input.threadId ?? '', reason: 'bad_input',
      error: 'approvalMode must be "manual", "accept_edits" or "auto"',
    };
  }

  let threadId = input.threadId;
  if (!threadId) {
    const created = await deps.storage.threads.create({ model });
    threadId = created.id;
  }

  // Heal an orphaned HITL wait first (§2.5)
  await reclaimIfOrphaned(deps, threadId);

  const state = await deps.kv.get(`agent:state:${threadId}`);
  const thread = await deps.storage.threads.get(threadId);
  if (!thread) return { accepted: false, threadId, error: 'Thread not found' };
  const initialState = thread.state;
  if (ACTIVE_STATES.includes(state as ExecutionState) || ACTIVE_STATES.includes(thread.state)) {
    // The caller asked for the prompt to go to the active run instead. An
    // edit cannot: it would rewrite turns the run is working from.
    if (input.ifActive && !input.editMessageId) {
      // The mode first: written after the steer, a failed write would answer
      // an error for a prompt that is already queued, and a retry would
      // queue it twice.
      if (approvalMode) await writeApprovalMode(deps, threadId, approvalMode);
      const steered = await steer(deps, agent, {
        threadId, prompt: input.prompt, mode: input.ifActive,
        ...(input.attachments ? { attachments: input.attachments } : {}),
        ...(input.clientMessageId ? { clientMessageId: input.clientMessageId } : {}),
        ...(input.state ? { state: input.state } : {}),
        // A session's report stays one when it is queued.
        ...(SESSION_REPORT in input ? { [SESSION_REPORT]: (input as any)[SESSION_REPORT] } : {}),
      });
      return {
        accepted: steered.accepted, threadId,
        ...(steered.runId ? { runId: steered.runId } : {}),
        state: thread.state,
        ...(steered.error ? { error: steered.error } : {}),
        ...(steered.reason ? { reason: steered.reason } : {}),
        steered: true,
        ...(steered.messageId ? { messageId: steered.messageId } : {}),
      };
    }
    return { accepted: false, threadId, reason: 'active_run', error: 'Thread has an active run' };
  }

  // Billing pre-execution check (§4) — user-injected hook. A refusal is
  // published on the thread as well as returned, so every client on the
  // thread sees it. It is live only: no run exists yet, and a user who keeps
  // pressing Send must not grow the thread by a row each time.
  if (deps.config.billingPreCheck) {
    const check = await deps.config.billingPreCheck({
      threadId,
      state: input.state ?? {},
      stage: 'dispatch',
      publishEvent: (type, payload, options) => publishEvent(deps, threadId, type, payload, options),
    });
    if (!check.ok) {
      const error = check.error ?? 'Billing check failed';
      await publishNotice(deps, threadId, 'RUN_REFUSED', { reason: 'billing', error });
      return { accepted: false, threadId, reason: 'billing', error };
    }
  }

  // Overload check (§2.8), BEFORE anything is written: a queue at its depth
  // cap refuses the run outright, the thread stays as it was, and the caller
  // can say "try again shortly". Only new work is refused here; a retry, a
  // resume or an expiry belongs to a run already under way and always goes in.
  if (deps.config.maxQueueDepth > 0) {
    let ready: number | undefined;
    try {
      ready = (await deps.queue.stats()).ready;
    } catch (err) {
      if (!(err instanceof UnsupportedError)) throw err;
    }
    if (ready !== undefined && ready >= deps.config.maxQueueDepth) {
      ((deps.log ?? console) as { warn?: (m: string, ...r: unknown[]) => void }).warn?.(
        'run refused: queue full', { threadId, ready, maxQueueDepth: deps.config.maxQueueDepth },
      );
      await publishNotice(deps, threadId, 'RUN_REFUSED', { reason: 'queue_full', error: new QueueFullError().message });
      return { accepted: false, threadId, reason: 'queue_full', error: 'The assistant is busy right now. Try again shortly.' };
    }
  }

  // A caller-named run (§2.1) is checked before anything is written: a reused
  // id must refuse, never resend.
  // A new run on an ended session's thread reopens the session (it is not a
  // plain chat): the session's own agent runs, linked and billed to the main
  // thread. startSession's own first run names its parent and skips this.
  // An inbox run (a message that waited for the last run to end) carries
  // the session on too.
  let resume: SessionResume | null = null;
  if (!opts.parentRunId) {
    const r = await prepareSessionResume(deps, agent, threadId);
    if (r && 'reason' in r) return { accepted: false, threadId, reason: r.reason, error: r.error };
    if (r) {
      resume = r;
      agent = r.agent;
      opts = { ...opts, parentRunId: r.link.parentRunId, depth: r.link.depth };
      // The session carries on as it ran first: its own model and budgets,
      // not the caller's (a main agent, or a UI's model picker).
      const l = r.link;
      model = l.model ?? agent.spec.model ?? 'gpt-4o';
      input = {
        ...input, model,
        ...(l.tokenBudget && input.tokenBudget === undefined ? { tokenBudget: l.tokenBudget } : {}),
        ...(l.costBudgetMicros && input.costBudgetMicros === undefined ? { costBudgetMicros: l.costBudgetMicros } : {}),
        ...(l.providerOptions && input.providerOptions === undefined ? { providerOptions: l.providerOptions as any } : {}),
      };
    }
  }

  if (input.runId && (await deps.admin.runs.get(input.runId))) {
    return { accepted: false, threadId, error: 'Run id already used' };
  }
  if (input.maxSteps !== undefined && (!Number.isInteger(input.maxSteps) || input.maxSteps < 0)) {
    return { accepted: false, threadId, error: 'maxSteps must be zero or a positive number' };
  }
  // A run may cap itself below the config, never above it. 0 keeps the
  // config's.
  const maxSteps = Math.min(input.maxSteps ?? 0, deps.config.maxSteps);

  // Edit + resend (§5.1): the edited turn and everything it led to are
  // dropped, then the new text is appended in its place — one thread, no
  // forking. Only a user turn may be edited: cutting from anywhere else can
  // strip a tool result off the assistant tool-call that produced it, and a
  // dangling call is a conversation no provider accepts.
  if (input.editMessageId) {
    // Only the main agent's turns are editable — a nested run's stream is
    // never addressed from the outside (§2.7)
    const history = await deps.storage.messages.list(threadId, { agentId: null });
    const target = history.find((m) => m.id === input.editMessageId);
    if (!target) return { accepted: false, threadId, error: 'Message not found' };
    if (target.role !== 'user') {
      return { accepted: false, threadId, error: 'Only a user message can be edited' };
    }
  }

  // The durable store already provides an atomic state claim. Do this before
  // editing or appending history, so only the winning send changes the thread.
  const runId = input.runId || randomUUID();
  const previousRunId = await deps.kv.get(runIdKey(threadId));
  // The thread now belongs to this run: every later state change names it, so
  // a run that is stopped or replaced can never move the thread (§3.4).
  const admitted = await transition(deps, threadId, {
    from: [initialState], to: 'QUEUED', newRunId: runId, model,
  });
  if (!admitted) return { accepted: false, threadId, reason: 'active_run', error: 'Thread has an active run' };

  let installed = false;
  let resumeMarked = false;
  try {
    await deps.kv.set(runIdKey(threadId), runId, { exSeconds: THREAD_KEY_TTL_SECONDS });
    installed = true;

    // The run's durable record opens here (§2.9), QUEUED: no worker has it
    // yet. A thread accumulates many runs and Thread.state only ever describes
    // the latest, so this is the only place "what happened, how long, what did
    // it cost" can be answered from. It remembers when it was enqueued, so the
    // wait is visible while it lasts and measurable once it ends.
    const enqueuedAt = new Date();
    await deps.admin.runs.start({
      id: runId, threadId, agent: agent.name, model, state: 'QUEUED', enqueuedAt,
      ...(opts.parentRunId ? { parentRunId: opts.parentRunId, depth: opts.depth ?? 1 } : {}),
      costBudgetMicros: input.costBudgetMicros ?? 0, maxSteps,
      // What this run was asked to do (§2.9) — without it a dashboard can show
      // that a run was slow but not what it was slow at.
      ...(deps.config.recordPayloads
        ? {
            prompt:
              input.prompt.length > deps.config.payloadCapChars
                ? `${input.prompt.slice(0, deps.config.payloadCapChars)}…`
                : input.prompt,
            tokenBudget: input.tokenBudget ?? null,
            runState: input.state ?? null,
            providerOptions: providerOptionsFor(deps, agent, input),
          }
        : {}),
    });

    if (!await dispatchActive(deps, threadId, runId)) {
      return { accepted: false, threadId, runId, error: 'Run was stopped before dispatch' };
    }

    if (input.editMessageId) {
      await deps.storage.messages.deleteFrom(threadId, input.editMessageId);
      // Other clients are showing turns that no longer exist (§2.2). The tab
      // that made the edit truncated its own view; every other one needs telling.
      await publish(deps, threadId, 'MESSAGES_DROPPED', { fromMessageId: input.editMessageId });
    }

    // A run started from the inbox has no turn of its own: its segment takes
    // the inbox, and those are its turns.
    if (!fromInbox) {
      const userMessage = await deps.storage.messages.append(threadId, {
        role: 'user',
        content: inputContent(input),
      });

      // The user's turn goes on the bus like everything else (§2.2). Without it
      // a second client watching the same thread sees the reply stream in with
      // no question in front of it — the sending tab had only ever added the
      // message to its own local state.
      await publish(deps, threadId, 'MESSAGE_APPENDED', {
        id: userMessage.id,
        role: userMessage.role,
        content: userMessage.content,
        agentId: userMessage.agentId,
        createdAt: userMessage.createdAt,
        // The sender's own name for it (see RunInput.clientMessageId).
        ...(input.clientMessageId ? { clientMessageId: input.clientMessageId } : {}),
      });
    }

    // Admission already set durable QUEUED. Never overwrite a stop that
    // arrived while history was being persisted.
    if (!await dispatchActive(deps, threadId, runId)) {
      return { accepted: false, threadId, runId, error: 'Run was stopped before dispatch' };
    }
    // A durable run boundary lets reconnecting clients distinguish this turn's
    // in-flight chunks from earlier completed turns. It names the run and when
    // it was accepted; the worker that picks it up publishes RUNNING with the
    // moment work started, so a client's clock measures work, not waiting.
    await publish(deps, threadId, 'STATE_CHANGE', { state: 'QUEUED', runId, enqueuedAt });

    // What started the thread (§2.9), recorded once: the first dispatched
    // run's parameters. A later run never overwrites it. Observability must
    // never fail a run, so this is best-effort.
    await deps.admin.threads
      .upsert({
        id: threadId, state: 'QUEUED', model,
        startedWith: {
          runId, agent: agent.name, model, at: enqueuedAt,
          ...(deps.config.recordPayloads
            ? {
                prompt: capText(input.prompt, deps.config.payloadCapChars),
                tokenBudget: input.tokenBudget ?? null,
                state: input.state ?? null,
                providerOptions: providerOptionsFor(deps, agent, input),
              }
            : {}),
        },
      })
      .catch(() => undefined);

    // A mode sent with the run is the thread's from now on. Written before
    // the job exists, so the run's first call already follows it.
    if (approvalMode) await writeApprovalMode(deps, threadId, approvalMode);
    if (!await dispatchActive(deps, threadId, runId)) {
      return { accepted: false, threadId, runId, error: 'Run was stopped before dispatch' };
    }
    // Last, just before the job is queued: the worker must find the link
    // naming this run, and a run refused before here leaves the session as
    // it was.
    if (resume) {
      await markSessionResumed(deps, threadId, resume, runId);
      resumeMarked = true;
    }
    await enqueueJob(deps, {
      threadId, runId, model, agent: agent.name,
      enqueuedAt: enqueuedAt.getTime(),
      dispatchedAt: enqueuedAt.getTime(),
      ...(maxSteps ? { maxSteps } : {}),
      ...(input.partitionKey ? { partitionKey: input.partitionKey } : {}),
      // Persisted on the ticket so a worker — or a resume after an approval,
      // hours later, in another process — rehydrates the same state (§2.10).
      ...(input.state ? { state: input.state } : {}),
      tokenBudget: input.tokenBudget,
      costBudgetMicros: input.costBudgetMicros,
      providerOptions: input.providerOptions,
    });

    return { accepted: true, threadId, runId, state: 'QUEUED' };
  } catch (err) {
    const error = err instanceof Error ? err.message : String(err);
    await failDispatch(deps, threadId, runId, model, error, installed ? undefined : previousRunId);
    // The session was marked as carried on, but its run never got queued:
    // end it, so it does not stay "running".
    if (resumeMarked) await finishSession(deps, threadId, runId, 'FAILED', error).catch(() => undefined);
    return {
      accepted: false, threadId, runId, error,
      ...(err instanceof QueueFullError ? { reason: 'queue_full' as const } : {}),
    };
  }
}

/** Stop can arrive while a request is still preparing its dispatch. */
async function dispatchActive(deps: RuntimePorts, threadId: string, runId: string): Promise<boolean> {
  const current = await deps.kv.get(runIdKey(threadId));
  const thread = await deps.storage.threads.get(threadId);
  if (current === runId && thread?.state === 'QUEUED') return true;
  await recordStoppedRun(deps, runId, new Date());
  if (current === runId && thread?.state === 'CANCELLED') {
    await deps.kv.set(`agent:state:${threadId}`, 'CANCELLED', { exSeconds: THREAD_KEY_TTL_SECONDS });
  }
  return false;
}

/** A rejected dispatch must not leave an active thread with no worker.
 *  Conditional cleanup cannot overwrite a stop or a newer run. */
async function failDispatch(
  deps: RuntimePorts, threadId: string, runId: string,
  model: string, error: string,
  previousRunId?: string | null,
): Promise<void> {
  const current = await deps.kv.get(runIdKey(threadId));
  // If installing the identity failed, the reservation can still be ours
  // under the prior id. Never close or modify that prior run's record.
  if (current !== runId && (previousRunId === undefined || current !== previousRunId)) return;
  if (!(await transition(deps, threadId, { from: ['QUEUED'], to: 'FAILED', runId, model }))) return;
  const endedAt = new Date();
  try {
    const prior = await deps.admin.runs.get(runId);
    if (prior) {
      await deps.admin.runs.patch(runId, {
        state: 'FAILED', stopReason: 'failed', error, endedAt,
        durationMs: endedAt.getTime() - new Date(prior.startedAt).getTime(),
      });
    }
  } catch { /* Operational history must not block dispatch recovery. */ }
  await publish(deps, threadId, 'STATE_CHANGE', {
    state: 'FAILED', stopReason: 'failed', runId, error, endedAt,
  });
}

/** The provider options a run is dispatched with (§3.1): config → spec →
 *  input, each winning over the one before, per provider namespace. Null when
 *  no level sets any, so the column stays empty rather than `{}`. */
function providerOptionsFor(
  deps: RuntimePorts,
  agent: RegisteredAgent,
  input: RunInput,
): Record<string, unknown> | null {
  const merged = mergeProviderOptions(
    mergeProviderOptions(deps.config.providerOptions, agent.spec.providerOptions),
    input.providerOptions,
  );
  return merged && Object.keys(merged).length > 0 ? merged : null;
}

function capText(text: string, limit: number): string {
  return text.length > limit ? `${text.slice(0, limit)}…` : text;
}
