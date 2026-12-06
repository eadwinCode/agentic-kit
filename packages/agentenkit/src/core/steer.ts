import { randomUUID } from 'node:crypto';
import type {
  CancelSteerInput,
  CancelSteerResult,
  RuntimePorts,
  SteerInput,
  SteerResult,
} from '../ports/runtime.js';
import type { RegisteredAgent } from './agent.js';
import type { ExecutionState } from './types.js';
import { reclaimIfOrphaned } from './reclaim.js';
import { currentRunId, interruptKey, setInboxHint, THREAD_KEY_TTL_SECONDS } from './keys.js';
import { ACTIVE_STATES, publish, publishEvent, publishNotice } from './publish.js';
import { userContent } from './messages.js';
import { poke } from './hitl.js';
import { readInbox, unqueueMessage } from './inbox.js';

export const STEER_MODE_QUEUE = 'queue';
export const STEER_MODE_INTERRUPT = 'interrupt';

/** Send a message to the run a thread has now (see AgentHandle.steer). The
 *  message is saved in the run's inbox first, then the run is told: a hint in
 *  the kv, an interrupt when asked for, and a poke for a run that is parked
 *  or between segments. The run that holds the thread takes it from there. */
export async function steer(deps: RuntimePorts, agent: RegisteredAgent, input: SteerInput): Promise<SteerResult> {
  const { threadId } = input;
  const mode = input.mode || STEER_MODE_QUEUE;
  if (mode !== STEER_MODE_QUEUE && mode !== STEER_MODE_INTERRUPT) {
    return { accepted: false, threadId, reason: 'bad_input', error: 'Mode must be "queue" or "interrupt"' };
  }
  if (!input.prompt && !(input.attachments ?? []).some((a) => a.url)) {
    return { accepted: false, threadId, reason: 'bad_input', error: 'A message needs text or an image' };
  }

  await reclaimIfOrphaned(deps, threadId);
  const thread = await deps.storage.threads.get(threadId);
  if (!thread) return { accepted: false, threadId, error: 'Thread not found' };
  const hot = await deps.kv.get(`agent:state:${threadId}`);
  if (!ACTIVE_STATES.includes(hot as ExecutionState) && !ACTIVE_STATES.includes(thread.state)) {
    return {
      accepted: false, threadId, reason: 'no_active_run',
      error: 'No active run on this thread; send it with Run',
    };
  }
  const runId = await currentRunId(deps, threadId);

  const { queued, pending, unqueued } = await readInbox(deps, threadId);
  if (input.clientMessageId) {
    // A resend of a message already sent, still waiting or taken: nothing
    // new is saved or sent. One that was unqueued (cancelled, stopped,
    // failed) never reached a run, so its resend is a new message.
    const sent = queued.find((i) => i.clientMessageId === input.clientMessageId && !unqueued.has(i.id));
    if (sent) {
      return { accepted: true, threadId, ...(runId ? { runId } : {}), messageId: sent.id, mode: sent.mode as SteerResult['mode'] };
    }
  }
  if (pending.filter((i) => i.kind === 'message').length >= deps.config.steerInboxMax) {
    return {
      accepted: false, threadId, reason: 'inbox_full',
      error: 'Too many messages are waiting; try again when the run has taken some',
    };
  }

  if (deps.config.billingPreCheck) {
    const check = await deps.config.billingPreCheck({
      threadId,
      ...(runId ? { runId } : {}),
      state: input.state ?? {},
      stage: 'steer',
      publishEvent: (type, payload, options) => publishEvent(deps, threadId, type, payload, options),
    });
    if (!check.ok) {
      const error = check.error ?? 'Billing check failed';
      await publishNotice(deps, threadId, 'RUN_REFUSED', { reason: 'billing', error });
      return { accepted: false, threadId, reason: 'billing', error };
    }
  }

  const messageId = randomUUID();
  await publish(deps, threadId, 'MESSAGE_QUEUED', {
    messageId,
    runId: runId ?? '',
    mode,
    content: userContent(input.prompt, input.attachments),
    ...(input.clientMessageId ? { clientMessageId: input.clientMessageId } : {}),
    queuedAt: new Date().toISOString(),
  });
  // The message is durable: only now is the run told.
  await setInboxHint(deps, threadId);
  if (mode === STEER_MODE_INTERRUPT) {
    await deps.kv.set(interruptKey(threadId), randomUUID(), { exSeconds: THREAD_KEY_TTL_SECONDS });
  }
  // A poke that fails is not the sender's problem: the message is saved, and
  // the run's own look, or a later poke, still finds it.
  await poke(deps, threadId, runId, agent.name).catch((err) => {
    (deps.log ?? console).error('wake not queued for a steer message', { threadId, runId, messageId, err });
  });
  return { accepted: true, threadId, ...(runId ? { runId } : {}), messageId, mode };
}

/** Take back a steer message the run has not taken yet. */
export async function cancelSteer(deps: RuntimePorts, input: CancelSteerInput): Promise<CancelSteerResult> {
  const { queued } = await readInbox(deps, input.threadId);
  const item = queued.find((i) => i.id === input.messageId);
  if (!item) return { accepted: false, error: 'Message not found' };
  const current = await currentRunId(deps, input.threadId);
  const claim = await unqueueMessage(deps, input.threadId, item, 'cancelled', current);
  if (!claim.won) {
    return {
      accepted: false,
      error: claim.held === 'cancelled' ? 'This message was already cancelled' : 'The run has already taken this message',
    };
  }
  // With no other interrupt waiting, the run must not cut a call for
  // nothing. Best-effort: a cut with nothing to take only costs a step.
  if (item.mode === STEER_MODE_INTERRUPT) {
    try {
      await dropInterrupt(deps, input.threadId);
    } catch (err) {
      ((deps.log ?? console) as { warn?: (m: string, ...r: unknown[]) => void }).warn?.(
        'interrupt not withdrawn after a cancel',
        { thread: input.threadId, err },
      );
    }
  }
  return { accepted: true };
}

/** Clears the interrupt key when no interrupt message waits. The key is read
 *  before the inbox, and only that value is cleared: a steer's message is
 *  saved before its key is set, so an interrupt that came after the read
 *  keeps its key. */
async function dropInterrupt(deps: RuntimePorts, threadId: string): Promise<void> {
  const nonce = await deps.kv.get(interruptKey(threadId));
  if (nonce === null || nonce === undefined) return;
  const { pending } = await readInbox(deps, threadId);
  if (pending.some((i) => i.kind === 'message' && i.mode === STEER_MODE_INTERRUPT)) return;
  await deps.kv.delIfValue(interruptKey(threadId), nonce);
}
