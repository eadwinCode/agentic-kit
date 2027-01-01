import { generateText, isStepCount, streamText } from 'ai';
import type { LanguageModel } from 'ai';
import type { RuntimePorts, StepRecord } from '../ports/runtime.js';
import type { AgentKind, ProviderOptions } from './types.js';
import type { AgentRunState } from './state.js';
import type { FinishCheckFn, FinishCheckInfo, PrepareStepFn, SystemFn } from '../ports/runtime.js';
import { DEFAULT_MAX_FINISH_CHECKS } from '../ports/runtime.js';
import { FINISH_CHECK_SOURCE, hostNoteContent, OUTPUT_LIMIT_SOURCE, systemAsUser } from './messages.js';
import { countHostNotes, cutStep, cutTextSoFar, type CutResult, MAX_OUTPUT_RETRIES, OUTPUT_LIMIT_NOTE } from './cutoff.js';
import type { RegisteredAgent } from './agent.js';
import { systemCacheMessage } from './cache.js';
import {
  fillTokens,
  providerMeta,
  type RunLedger,
  type TokenAttribution,
} from './usage.js';
import { estimateTokens } from './context.js';
import { contentTokens, withViewedImages } from './images.js';
import type { NewUsage } from './types.js';
import { ChunkBatcher, chunkPayload, drainOrThrow } from './stream.js';
import { publish, publishNotice } from './publish.js';
import { defaultCheckCostBudgetExhausted, defaultCheckTokenBudgetExhausted } from './budget.js';
import { HITL_PARKED } from './hitl.js';
import { RunLockLostError } from './lease.js';
import { StepLimit, withStepLimit } from './steplimit.js';
import {
  ChunkMapper,
  finishedByProvider,
  storedToolResults,
  thrownByTool,
  toModelMessages,
  toStoredMessages,
} from './sdk.js';

/** True for the sentinel a parked `requiresConfirmation` tool returns (§2.5).
 *  It is never a real tool result and is never persisted. */
export const isParked = (result: unknown): boolean =>
  typeof result === 'object' &&
  result !== null &&
  (result as Record<string, unknown>)[HITL_PARKED] !== undefined;

/** One platform-owned step (§2.1, §5.6): a single SDK round-trip that stops
 *  after one step. The SDK executes the step's tool calls and reports a
 *  structured result; whether to continue is the loop's decision, never
 *  the SDK's. */
export interface StepResult {
  text: string;
  finishReason: string;
  usage: Record<string, number> | undefined;
  /** Assistant + tool messages this step produced, in the stored shape —
   *  appended to the conversation (in memory AND storage) before the next
   *  step. */
  responseMessages: Array<{ role: string; content: unknown }>;
  /** The step's executed tool calls and their results. */
  toolResults: Array<{ toolCallId: string; toolName: string; args: unknown; result: unknown }>;
  /** Provider metadata for this step — the only place a cache hit is reported
   *  (§2.6). Without carrying it, cachedInputTokens can never be anything but
   *  zero. */
  providerMetadata?: Record<string, Record<string, unknown> | undefined>;
  /** The response id and headers, where the SDK reported them. A gateway
   *  bills through a header, so a receipt pricer reads it from there (§4). */
  response?: { id?: string; headers?: Record<string, string> };
  /** What actually reached the client before the call ended. Set even when
   *  the call failed or was stopped mid-stream, so the tokens of a cut-off
   *  call can still be estimated and billed. */
  streamedText?: string;
  /** False when no finish ever arrived: the stream was cut off by a stop or a
   *  provider failure, and the counters are not the provider's own. */
  finished: boolean;
  /** The model was writing, or had written, a tool call in this reply. One
   *  the provider runs itself, such as a web search, does not count. */
  hasToolCall: boolean;
  /** Results written for the calls of a reply cut off at its output limit. */
  cutResults: CutResult[];
}

export async function executeStep(
  agent: RegisteredAgent,
  call: {
    kind: AgentKind;
    model: LanguageModel;
    messages: Array<any>;
    tools: Record<string, any>;
    providerOptions?: ProviderOptions;
    abortSignal: AbortSignal;
    /** Every SDK stream part, raw, and the platform chunk it maps to (null
     *  when it has none). */
    onChunk?: (chunk: unknown, platform: unknown | null) => Promise<void>;
    /** Called when the model's stream for the step has finished. */
    onModelDone?: () => void;
    /** Overrides the user's spec args — a nested run brings its own persona
     *  and must not inherit the parent's (§2.7). */
    system?: string;
    /** Move the system prompt into `messages` as a stamped message so it can
     *  carry a cache breakpoint (§2.6). As the SDK's `system:` string it
     *  reaches the provider with no metadata channel and never caches. */
    cacheSystemPrompt?: boolean;
    /** Filled as the stream runs, so a call cut off half way still knows how
     *  much it produced and can be billed for it (§4). `answered` is true
     *  once the model sent anything at all: text, thinking or a tool call. */
    partial?: { text: string; answered: boolean };
  },
): Promise<StepResult> {
  // Ownership rule (§3.1): user args spread FIRST, platform keys LAST. The
  // user's stream callbacks are stripped here and re-chained by the platform
  // (onChunk below, onFinish at finalize) so the SDK can never own them.
  const {
    onChunk: _userOnChunk,
    onFinish: _userOnFinish,
    onStepFinish: userOnStepFinish,
    onStepEnd: userOnStepEnd,
    onEnd: _userOnEnd,
    system: specSystem,
    instructions: specInstructions,
    stopWhen: _stopWhen,
    maxSteps: _maxSteps,
    // Platform hooks, not SDK options: the engine calls these itself.
    systemFn: _systemFn,
    prepareStep: _prepareStep,
    onSettle: _onSettle,
    beforeFinish: _beforeFinish,
    maxFinishChecks: _maxFinishChecks,
    ...userArgs
  } = agent.args as Record<string, any>;

  // A nested run brings its own persona and must not inherit the parent's.
  const system = call.system ?? specInstructions ?? specSystem;
  const hoistSystem =
    call.cacheSystemPrompt === true && typeof system === 'string' && system.length > 0;

  const chunks = new ChunkMapper();
  let hasToolCall = false;
  const onStep = userOnStepEnd ?? userOnStepFinish;
  const shared = {
    ...userArgs,
    model: call.model,
    // Hoisted, the system prompt leads the messages and carries the
    // breakpoint; a fresh array each step leaves the loop's own array alone.
    // The stored shape is turned into the SDK's here, at the call, so the
    // loop and storage never see the SDK's.
    messages: toModelMessages(
      hoistSystem ? [systemCacheMessage(system), ...systemAsUser(call.messages)] : systemAsUser(call.messages),
    ),
    // The hoisted persona is a system message. The SDK refuses one in
    // `messages` unless told otherwise.
    allowSystemInMessages: true,
    tools: call.tools,
    // Every agent has view_image; an app's own activeTools list must not hide
    // it. Go has no such option.
    ...(Array.isArray(userArgs.activeTools) && call.tools?.view_image && !userArgs.activeTools.includes('view_image')
      ? { activeTools: [...userArgs.activeTools, 'view_image'] }
      : {}),
    abortSignal: call.abortSignal,
    stopWhen: isStepCount(1), // the loop owns continuation
    ...(hoistSystem || system === undefined ? {} : { instructions: system }),
    // Provider-specific options (§3.1).
    ...(call.providerOptions ? { providerOptions: call.providerOptions } : {}),
    onChunk: async ({ chunk }: any) => {
      if ((chunk?.type === 'tool-input-start' || chunk?.type === 'tool-call') && !chunk.providerExecuted) hasToolCall = true;
      const platform = chunks.map(chunk);
      // Accumulated first, so the text is already banked if the call is
      // stopped before its finish arrives (§4).
      if (call.partial && chunk?.type === 'text-delta') {
        call.partial.text += chunk.text ?? '';
      }
      await call.onChunk?.(chunk, platform);
    },
    ...(onStep ? { onStepEnd: (step: any) => onStep(step) } : {}), // user callback still fires
  };

  if (call.kind === 'stream-text') {
    const result = streamText(shared as any);
    // streamText is lazy: drain the full stream so onChunk fires per part, and
    // let a provider failure throw here rather than hanging on promises that
    // never settle (see drainOrThrow).
    await drainOrThrow(result.stream, (part) => {
      const type = (part as { type?: string } | null)?.type ?? '';
      if (call.partial && /^(text|reasoning|tool)-/.test(type)) call.partial.answered = true;
      if (type === 'finish-step') call.onModelDone?.();
    });

    const [text, step, responseMessages] = await Promise.all([
      result.text,
      result.finalStep,
      result.responseMessages,
    ]);
    const thrown = thrownByTool(step.content as any);
    if (thrown !== undefined) throw thrown;
    return {
      text,
      finishReason: step.finishReason,
      usage: step.usage as any,
      ...stepMessages(step, responseMessages),
      toolResults: storedToolResults(step.toolResults as any),
      providerMetadata: step.providerMetadata as any,
      response: { id: step.response?.id, headers: step.response?.headers },
      streamedText: call.partial?.text || text,
      finished: finishedByProvider(step.finishReason, step.rawFinishReason),
      hasToolCall,
    };
  }

  const result = await generateText(shared as any);
  if (call.partial) call.partial.answered = true;
  const step = result.finalStep;
  const thrown = thrownByTool(step.content as any);
  if (thrown !== undefined) throw thrown;
  return {
    text: result.text,
    finishReason: step.finishReason,
    usage: step.usage as any,
    ...stepMessages(step, result.responseMessages),
    toolResults: storedToolResults(step.toolResults as any),
    providerMetadata: step.providerMetadata as any,
    response: { id: step.response?.id, headers: step.response?.headers },
    streamedText: result.text,
    finished: true,
    hasToolCall: step.toolCalls.some((c) => !c.providerExecuted),
  };
}

/** The messages a step adds to the conversation, in the stored shape. */
function stepMessages(
  step: { finishReason: string; toolCalls: ReadonlyArray<any> },
  messages: unknown,
): Pick<StepResult, 'responseMessages' | 'cutResults'> {
  const stored = toStoredMessages(messages as any) as any;
  if (step.finishReason !== 'length') return { responseMessages: stored, cutResults: [] };
  const cut = cutStep(stored, step.toolCalls);
  return { responseMessages: cut.messages as any, cutResults: cut.added };
}

/** Keep a recorded value small: one oversized tool result should not be able
 *  to bloat the operational store (§2.9). Structured values are truncated by
 *  their serialised form so the shape stays readable. */
const cap = (text: string | undefined, limit: number): string | null =>
  !text ? null : text.length > limit ? `${text.slice(0, limit)}…` : text;

function capValue(value: unknown, limit: number): unknown {
  if (value === undefined) return null;
  if (typeof value === 'string') return cap(value, limit);
  const json = JSON.stringify(value) ?? 'null';
  return json.length <= limit ? value : `${json.slice(0, limit)}…`;
}

/** Call `started` as each tool of the step begins (see
 *  Steering.toolsStarted). The tools are otherwise as given. */
function withToolsStarted(tools: Record<string, any>, started: () => void): Record<string, any> {
  const out: Record<string, any> = {};
  for (const [name, t] of Object.entries(tools)) {
    const execute = (t as any)?.execute;
    out[name] = typeof execute === 'function'
      ? { ...t, execute: (args: unknown, opts: unknown) => { started(); return execute(args, opts); } }
      : t;
  }
  return out;
}

export { RunLedger, seedRunLedger } from './usage.js';

export interface LoopInput {
  /** Whose stream this loop persists to (§2.7). `null` is the main agent. */
  agentId: string | null;
  /** The run these steps belong to (§2.9) — a thread has many runs, so a step
   *  marker without it cannot be attributed to one. */
  runId?: string;
  kind: AgentKind;
  model: LanguageModel;
  /** Seeded context: compacted history for the main agent, the brief plus its
   *  own persisted turns for a nested run. Mutated as steps are appended. */
  messages: Array<any>;
  tools: Record<string, any>;
  maxSteps: number;
  abortSignal: AbortSignal;
  /** True once the run lock is gone (§3.4): another worker may own the
   *  thread, so this loop must not write another step to it. */
  fenced?: () => boolean;
  /** Writes the parks raised during a step, once that step is saved (see
   *  ParkBox). Only the main loop sets it: a nested run's parks wait for the
   *  main agent's step. */
  commitParks?: () => Promise<void>;
  providerOptions?: ProviderOptions;
  /** Cumulative cap for the whole run, checked against the shared ledger. */
  tokenBudget?: number;
  /** Money cap for the whole run (§4), checked between the same steps. */
  costBudgetMicros?: number;
  /** The DISPATCHED run every call here is billed to (§4). A nested loop's
   *  `runId` is its own; this stays the parent's, so one run's whole bill,
   *  delegated work included, is a single query. */
  billingRunId?: string;
  /** The registry key the model was resolved from — what a price list is
   *  usually keyed by. */
  modelKey?: string;
  /** The wire id that key resolved to (`wireId(resolved, key)`), for a price
   *  list keyed by wire ids instead. */
  modelId?: string;
  /** The name that goes on the bill line: the registered handle for the main
   *  run, the delegation's name for a nested one. */
  agentName?: string;
  /** Every raw chunk, as the SDK streams it: the host's own callback. */
  onChunk?: (chunk: unknown) => Promise<void>;
  /** Publishes a chunk as an event. Deltas reach it merged (see ChunkBatcher),
   *  and everything a step streamed is out before the step is committed. */
  publishChunk?: (chunk: unknown) => Promise<void>;
  /** Calls whose tool failed (see withHitl), for their tool-result chunk. */
  toolErrors?: Map<string, string>;
  /** Persona for a nested run; omitted, the agent's own spec `system` stands. */
  system?: string;
  /** Builds the persona per step with the run's state (§3.1); wins over
   *  `system`. What the agent is acting on may change between steps. */
  systemFn?: SystemFn;
  /** Edits the prompt for one step, just before it is sent. See PrepareStepFn. */
  prepareStep?: PrepareStepFn;
  /** The run's state (§2.10), handed to `systemFn` and `prepareStep`. */
  state?: AgentRunState;
  /** Carry the system prompt as a stamped message rather than the SDK's
   *  `system:` string, so it can hold a cache breakpoint (§2.6). */
  cacheSystemPrompt?: boolean;
  /** Kept up to date with the steps this loop has saved and the tokens it
   *  spent, so a caller still knows both when the loop throws part way. */
  progress?: { steps: number; attribution?: TokenAttribution };
  /** Keeps the prompt under the compaction line between steps (§2.6).
   *  Absent never compacts inside the loop. */
  compaction?: StepCompaction;
  /** Takes what waits in the run's inbox into the history and returns the
   *  turns it appended (steer messages, detached parks' results). Main loop
   *  only; a nested loop never takes. */
  takeInbox?: () => Promise<Array<{ role: string; content: unknown }>>;
  /** Cuts the model call in flight when an interrupt comes (see Steering).
   *  Main loop only. */
  steering?: Steering;
  /** Forgets the parks a cut step raised: the step is dropped, so they never
   *  happened. */
  dropParks?: () => void;
  /** Checked before the run ends on a final answer (see FinishCheckFn). Main
   *  loop only; absent never checks. */
  finishCheck?: FinishCheck;
}

/** The main loop's check before a run ends on a final answer. One is made per
 *  run segment and shared by every loop in it, so a retry after a too-long
 *  prompt does not get a fresh count. */
export class FinishCheck {
  private done = 0;
  private loaded = false;

  constructor(
    private readonly check: FinishCheckFn,
    /** The most notes the check may add in one run. */
    private readonly max: number | undefined,
    /** Reads how many notes the run already has (from earlier segments of
     *  it: a park, a retry). Absent means none. */
    private readonly count?: () => Promise<number>,
  ) {}

  /** Runs the check, once the run has room for another note. Returns the
   *  trimmed note, or '' when the run should end. A check that throws is
   *  logged and read as ''. */
  async note(deps: RuntimePorts, info: Omit<FinishCheckInfo, 'check'>): Promise<string> {
    const log = (deps.log ?? console) as { warn?: (m: string, ...r: unknown[]) => void };
    if (!this.loaded && this.count) {
      try {
        this.done = await this.count();
      } catch (err) {
        log.warn?.('finish check skipped: could not count the run\'s notes', { run: info.runId, err });
        return '';
      }
    }
    this.loaded = true;
    const limit = this.max && this.max > 0 ? this.max : DEFAULT_MAX_FINISH_CHECKS;
    if (this.done >= limit) return '';
    let note: string | undefined;
    try {
      note = await this.check({ ...info, check: this.done + 1 });
    } catch (err) {
      // A stop is not a failure.
      if (!info.abortSignal.aborted) log.warn?.('finish check failed; the run ends', { run: info.runId, err });
      return '';
    }
    const trimmed = typeof note === 'string' ? note.trim() : '';
    if (trimmed) this.done += 1;
    return trimmed;
  }
}

/** One segment's steering state (main agent only). An interrupt cuts the
 *  model call in flight; one that comes between calls waits for the top of
 *  the next step. Each interrupt is a nonce, acted on once. */
export class Steering {
  private cancelStep: (() => void) | null = null;
  private pending = false;
  private seen = '';
  private cut = false;

  /** An interrupt came, named by `nonce`. */
  interrupt(nonce: string): void {
    if (nonce === this.seen) return;
    this.seen = nonce;
    if (this.cancelStep) {
      this.cut = true;
      this.cancelStep();
    } else {
      this.pending = true;
    }
  }

  /** A model call starts: an interrupt now calls `cancel`. Returns what to
   *  call once the call is over. */
  stepStarted(cancel: () => void): () => void {
    this.cancelStep = cancel;
    this.cut = false;
    return () => {
      this.cancelStep = null;
    };
  }

  /** The step's model output is done and its tools start: the call is not
   *  cut any more. An interrupt from now on waits for the next boundary, so
   *  a cut never drops tool work and never runs a tool twice. */
  toolsStarted(): void {
    this.cancelStep = null;
  }

  /** Whether an interrupt cut the last call. */
  wasCut(): boolean {
    return this.cut;
  }

  /** Whether an interrupt came between calls; clears it. */
  takePending(): boolean {
    const p = this.pending;
    this.pending = false;
    return p;
  }

  /** The inbox was taken: the interrupt named `nonce` is done with. */
  markTaken(nonce: string | null): void {
    if (nonce) this.seen = nonce;
    this.pending = false;
  }
}

/** What the loop needs to compact a thread between the steps of one run, not
 *  only when the run starts (§2.6). Without it, a long run grows past the
 *  window step by step as tool calls and results pile up.
 *
 *  It compacts rarely and in big pieces: only once the prompt is past the
 *  line, and then down to the kept tail, so the cached prompt prefix holds
 *  for many steps in between. */
export interface StepCompaction {
  /** The size of the prompt the loop starts with, counted the way
   *  compactContext counts the stored history (see historyTokens). */
  tokens: number;
  /** The size past which the thread compacts (see compactionLine). */
  line: number;
  /** How much a compaction keeps word for word. After a compaction that could
   *  not get under the line, the prompt must grow by this much before the
   *  next try, so a step larger than the tail never makes the loop compact on
   *  every step. */
  tail: number;
  /** Summarizes the stored history and returns the new prompt and its size.
   *  The loop saves every step before the next one, so the stored history is
   *  the prompt the loop holds. */
  compact: () => Promise<{ messages: Array<any>; tokens: number }>;
}

export interface LoopOutcome {
  text: string;
  finishReason: string;
  /** What THIS loop spent — the caller records it against its own agentId. */
  attribution: TokenAttribution;
  tokensUsed: number;
  /** A requiresConfirmation tool parked: the segment ends here (§2.5). */
  parked: boolean;
  /** The parked call, when `parked`. */
  parkedToolCallId?: string;
  /** The abort signal fired mid-loop — a user stop (§2.1). */
  aborted: boolean;
  /** The last model call ended without a finish and without a user stop,
   *  and no error said why. The run must not be taken as finished. */
  interrupted: boolean;
  /** Iterations this loop completed (§2.9). */
  steps: number;
  /** The run hit its money cap and stopped between steps (§4). */
  costExhausted: boolean;
  /** The token check said the run is out of tokens (§2.1). */
  tokenExhausted: boolean;
}

/** The platform-owned loop (§2.1, §5.6), run by the main agent and by every
 *  nested run alike (§2.7).
 *
 *  One single-round-trip step per iteration. After EVERY step the produced
 *  messages are persisted under this loop's `agentId`, so a worker that dies
 *  mid-run resumes from the last step — and so a parked nested run can be
 *  re-entered later instead of restarted. Every continuation decision — tool
 *  results ready, budget spent, step ceiling, HITL park, user stop — is made
 *  here between steps, never inside the SDK. */
export async function runLoop(
  deps: RuntimePorts,
  agent: RegisteredAgent,
  threadId: string,
  input: LoopInput,
  ledger: RunLedger,
): Promise<LoopOutcome> {
  const attribution: TokenAttribution = {
    inputTokens: 0,
    cachedInputTokens: 0,
    outputTokens: 0,
    totalTokens: 0,
  };
  // The same object, so it holds every call recorded below, a cut one too.
  if (input.progress) input.progress.attribution = attribution;
  let tokensUsed = 0;
  let lastText = '';
  let lastFinishReason = '';
  let parked = false;
  let parkedToolCallId: string | undefined;
  let stepsLeft = input.maxSteps;
  let stepsRun = 0;
  // The prompt's size, and the size at which it next compacts. A prompt that
  // starts past the line was already compacted as far as it goes when the run
  // started, so it waits to grow by a tail's worth first.
  let promptTokens = input.compaction?.tokens ?? 0;
  let compactAt = input.compaction
    ? promptTokens > input.compaction.line ? promptTokens + input.compaction.tail : input.compaction.line
    : 0;
  let costExhausted = false;
  let tokenExhausted = false;
  let interrupted = false;
  // The input count of the last finished call. A call cut off before its
  // finish never reports one, and its prompt was the same size as the
  // previous step's plus a little, so this is the honest floor to bill.
  let lastInput = 0;
  // Replies cut off at the output limit (cutoff.ts): how often the run went
  // on, counted from the notes in the history so it holds across a park or a
  // retry, and the text so far of an answer cut off half way.
  let outputRetries: number | undefined;
  let cutText = await cutTextSoFar(deps, threadId, input);

  // Stores a host note, so the next request and any replay carry it, on a
  // part a client hides. The model reads it as a short user turn.
  const addHostNote = async (text: string, source: string) => {
    if (input.fenced?.()) throw new RunLockLostError();
    const content = hostNoteContent(text, source, input.runId);
    const row = await deps.storage.messages.append(threadId, { role: 'user', content, agentId: input.agentId });
    await publish(deps, threadId, 'MESSAGE_APPENDED', {
      id: row.id, role: row.role, content: row.content, agentId: row.agentId ?? null, createdAt: row.createdAt,
    });
    input.messages.push({ role: 'user', content });
    promptTokens += contentTokens(content);
  };
  // Whether the run may go on once more after a cut-off reply.
  const outputRetryLeft = async () => {
    try {
      outputRetries ??= await countHostNotes(deps, threadId, input.agentId, input.runId, OUTPUT_LIMIT_SOURCE);
    } catch (err) {
      (deps.log ?? console).error('cut-off reply not retried: could not count the run\'s notes', { run: input.runId, err });
      return false;
    }
    return outputRetries < MAX_OUTPUT_RETRIES;
  };

  // Budget checks BETWEEN steps (§2.1, §4): tokens, then money. The
  // defaults check the run's own caps; a host can give its own, such as
  // a live balance. A check that throws is logged and read as false: a
  // check that fails must never fail a run.
  const exhausted = async (name: string, run: () => boolean | Promise<boolean>) => {
    try {
      return await run();
    } catch (err) {
      (deps.log ?? console).error(`${name} check failed`, { run: input.billingRunId, err });
      return false;
    }
  };
  const checkTokens = deps.checkTokenBudgetExhausted ?? defaultCheckTokenBudgetExhausted;
  const checkCost = deps.checkCostBudgetExhausted ?? defaultCheckCostBudgetExhausted;
  // Runs both checks after `marker`'s step and marks the one that stops the
  // run.
  const capHit = async (marker: StepRecord, willContinue: boolean) => {
    const check = {
      ...(input.billingRunId ? { runId: input.billingRunId } : {}),
      threadId,
      agentId: input.agentId,
      ...(input.state ? { state: input.state } : {}),
      step: marker,
      willContinue,
      // A failed publish is logged, never thrown: a check that decided to
      // stop must stop, as in Go.
      publish: async (type: string, payload: Record<string, unknown>) => {
        try {
          await publish(deps, threadId, type, payload);
        } catch (err) {
          (deps.log ?? console).error('budget event not published', { run: input.billingRunId, type, err });
        }
      },
    };
    if (await exhausted('token budget', () => checkTokens({
      ...check,
      super: defaultCheckTokenBudgetExhausted,
      tokensUsed: ledger.tokensUsed,
      ...(input.tokenBudget ? { tokenBudget: input.tokenBudget } : {}),
    }))) {
      tokenExhausted = true;
      return true;
    }
    if (await exhausted('cost budget', () => checkCost({
      ...check,
      super: defaultCheckCostBudgetExhausted,
      costMicros: ledger.costMicros,
      ...(ledger.currency ? { currency: ledger.currency } : {}),
      ...(input.costBudgetMicros ? { costBudgetMicros: input.costBudgetMicros } : {}),
    }))) {
      costExhausted = true;
      return true;
    }
    return false;
  };

  // Takes the run's inbox into the history and the prompt; returns how many
  // turns it appended. Only the main loop has an inbox.
  const takeInbox = async (): Promise<number> => {
    if (!input.takeInbox) return 0;
    if (input.fenced?.()) throw new RunLockLostError(); // a take writes too
    const taken = await input.takeInbox();
    for (const m of taken) {
      input.messages.push(m);
      promptTokens += contentTokens(m.content);
    }
    return taken.length;
  };

  // A model call an interrupt cut (§ steering): nothing of it is saved, its
  // tool calls included, and it does not count as a step. The run goes on
  // with what the inbox holds. True when a budget check ends the run here.
  const interruptedStep = async (marker: StepRecord): Promise<boolean> => {
    // Only a notice: a failed publish is logged, and the run goes on.
    await publishNotice(deps, threadId, 'STEP_INTERRUPTED', { runId: input.runId, step: stepsRun + 1 }).catch((err) => {
      (deps.log ?? console).error('step interrupted notice not published', { threadId, runId: input.runId, err });
    });
    input.dropParks?.();
    stepsLeft++;
    if (await capHit(marker, true)) return true;
    await takeInbox();
    return false;
  };
  // The budget check's view of a cut step: it has no tokens of its own (its
  // usage row is already billed) and no tools.
  const cutMarker = (startedAt: number): StepRecord => ({
    runId: input.runId ?? '', threadId, agentId: input.agentId, index: stepsRun + 1,
    durationMs: Date.now() - startedAt, finishReason: '',
    inputTokens: 0, cachedInputTokens: 0, outputTokens: 0, totalTokens: 0, tools: [], at: new Date(),
  });

  while (stepsLeft > 0 && !input.abortSignal.aborted) {
    // An interrupt that came between calls: its message goes in before the
    // next call.
    if (input.steering?.takePending()) await takeInbox();
    stepsLeft--;
    const stepStartedAt = Date.now();
    // Built per step with the run's state (§3.1): what the agent is acting
    // on may have changed since the last step. A throw fails the step.
    const system = input.systemFn ? await input.systemFn(threadId, input.state ?? {}) : input.system;
    const viewed = withViewedImages(input.messages);
    const prompt = input.prepareStep
      ? await input.prepareStep(threadId, input.state ?? {}, viewed)
      : viewed;
    // What a call that was cut off is billed for its input: the last count on
    // this run or, when nothing finished yet, an estimate of what was sent.
    const spec = agent.args as Record<string, any>;
    const sentTokens = () =>
      lastInput || contentTokens(prompt) + contentTokens(system ?? spec.instructions ?? spec.system);
    // One round trip is bounded in wall time when stepTimeoutMs is set: a
    // model that accepts the call and never answers ends this step like any
    // failed step, and the run takes the retry policy (§2.8). A tool with its
    // own timeoutMs gets that long while it runs, and a call past it ends the
    // step the same way.
    const stepAbort = new AbortController();
    const onRunAbort = () => stepAbort.abort(input.abortSignal.reason);
    input.abortSignal.addEventListener('abort', onRunAbort, { once: true });
    const limit = new StepLimit(stepAbort, deps.config.stepTimeoutMs);
    // The error that cut the call, when there is one, rides along as the
    // cause: the message stays the same.
    const timeoutError = (cause?: unknown) =>
      new Error(`step ${stepsRun + 1} ran longer than ${limit.limit}ms`, cause === undefined ? undefined : { cause });
    const partial = { text: '', answered: false };
    let step: StepResult;
    const batcher = input.publishChunk ? new ChunkBatcher(input.publishChunk) : null;
    // An interrupt cuts this call; the step's own limit still applies.
    const steerDone = input.steering?.stepStarted(() => stepAbort.abort(new Error('the user sent a new message')));
    // Cut by an interrupt, not by a stop. A cut wins over the step's limit.
    const steered = () => !!input.steering?.wasCut() && !input.abortSignal.aborted;
    try {
      step = await executeStep(agent, {
        kind: input.kind,
        model: input.model,
        messages: prompt,
        tools: input.steering
          ? withToolsStarted(withStepLimit(input.tools, limit), () => input.steering!.toolsStarted())
          : withStepLimit(input.tools, limit),
        ...(input.steering ? { onModelDone: () => input.steering!.toolsStarted() } : {}),
        providerOptions: input.providerOptions,
        abortSignal: stepAbort.signal,
        onChunk:
          input.kind === 'stream-text'
            ? async (chunk: unknown, platform: unknown | null) => {
                const published = platform === null ? null : chunkPayload(platform, input.toolErrors);
                if (published !== null) await batcher?.push(published);
                await input.onChunk?.(chunk);
              }
            : undefined,
        system,
        cacheSystemPrompt: input.cacheSystemPrompt,
        partial,
      });
      await batcher?.flush(); // the step's text is out before anything below
    } catch (err) {
      await batcher?.flush();
      limit.stop();
      steerDone?.();
      input.abortSignal.removeEventListener('abort', onRunAbort);
      // The call ended without a finish: a user stop, an interrupt, or the
      // provider failing part way. Either way the provider billed for what it
      // had already produced, so the call is recorded rather than dropped —
      // with estimated counters where it never reported real ones (§4).
      // Nothing finished on this run yet, so estimate the prompt that was
      // certainly sent rather than billing the call as free.
      // A call the provider refused before it answered cost nothing, so it is
      // not recorded. One we cut off ourselves is not refused.
      const refused = !partial.answered && !input.abortSignal.aborted && !steered() && !limit.expired;
      const cut = unfinishedUsage(
        input,
        stepsRun + 1,
        partial.text,
        input.abortSignal.aborted || steered() ? 'aborted' : 'error',
        sentTokens(),
      );
      if (!refused && cut.totalTokens > 0) {
        const priced = await ledger.record(deps, threadId, cut);
        addAttribution(attribution, priced);
        tokensUsed += priced.totalTokens;
      }
      if (input.abortSignal.aborted) break; // user stop mid-step
      if (steered()) {
        if (await interruptedStep(cutMarker(stepStartedAt))) break;
        continue;
      }
      if (limit.expired) throw timeoutError(err); // → §2.8 retry policy
      throw err; // real failure → §2.8 redrive policy
    }
    limit.stop();
    steerDone?.();
    input.abortSignal.removeEventListener('abort', onRunAbort);
    if (limit.expired && !step.finished && !input.abortSignal.aborted && !steered()) {
      // The step's own deadline cut the stream: billed like any cut call,
      // then a failure for the retry policy.
      const cut = unfinishedUsage(input, stepsRun + 1, partial.text, 'error', sentTokens());
      if (cut.totalTokens > 0) {
        const priced = await ledger.record(deps, threadId, cut);
        addAttribution(attribution, priced);
        tokensUsed += priced.totalTokens;
      }
      throw timeoutError();
    }
    if (!step.finished) {
      // The stream ended with no finish and no error. Billed like any call cut
      // short, then handed back unfinished: the caller retries it rather than
      // taking the partial step as the run's end.
      const cut = unfinishedUsage(
        input,
        stepsRun + 1,
        partial.text,
        input.abortSignal.aborted || steered() ? 'aborted' : 'error',
        sentTokens(),
      );
      if (cut.totalTokens > 0) {
        const priced = await ledger.record(deps, threadId, cut);
        addAttribution(attribution, priced);
        tokensUsed += priced.totalTokens;
      }
      if (steered()) {
        if (await interruptedStep(cutMarker(stepStartedAt))) break;
        continue;
      }
      if (!input.abortSignal.aborted) interrupted = true;
      break;
    }

    // One priced usage row per model call (§4), recorded below once the step
    // is committed.
    const stepUsage: NewUsage = {
      runId: input.billingRunId,
      agentId: input.agentId,
      agentName: input.agentName,
      kind: 'step',
      step: stepsRun + 1,
      model: input.modelKey,
      modelId: input.modelId,
      outcome: 'finished',
      providerMetadata: providerMeta(step.providerMetadata, step.response),
      ...fillTokens(step.usage as any, step.providerMetadata),
    };
    if (limit.expired && !input.abortSignal.aborted) {
      // Time ran out as the finish came in: still a step past its limit, as
      // in Go. The call did finish, so its real counters are billed.
      const priced = await ledger.record(deps, threadId, { ...stepUsage, outcome: steered() ? 'aborted' : 'error' });
      addAttribution(attribution, priced);
      tokensUsed += priced.totalTokens;
      // A cut wins here too, as in Go: the step is dropped, not failed.
      if (steered()) {
        if (await interruptedStep(cutMarker(stepStartedAt))) break;
        continue;
      }
      throw timeoutError();
    }

    // The step is done, and its messages are the first thing it writes. A
    // worker that lost the lock meanwhile must not write them: the next
    // holder may already be writing its own. The call itself did happen and
    // the provider billed it, so its usage is still recorded.
    if (input.fenced?.()) {
      await ledger.record(deps, threadId, stepUsage);
      throw new RunLockLostError();
    }

    // Per-step durability (§5.6): append this step's turns BEFORE the next
    // step. A parked HITL tool result (the sentinel) is NOT a real result —
    // it is skipped here; the resumed segment appends the user's verdict. Only
    // the parked parts go: another tool in the same step that already ran
    // keeps its result, or the model would be told it never did.
    const persisted = step.responseMessages.flatMap((m) => {
      if (m.role !== 'tool') return [m];
      const parts = Array.isArray(m.content) ? m.content : [];
      const kept = parts.filter((p: any) => !isParked(p?.result));
      if (kept.length === 0) return [];
      return [kept.length === parts.length ? m : { ...m, content: kept }];
    });
    for (const m of persisted) {
      await deps.storage.messages.append(threadId, {
        role: m.role as any,
        content: m.content,
        agentId: input.agentId,
      });
      promptTokens += contentTokens(m.content);
    }
    input.messages.push(...step.responseMessages);

    // One priced usage row per model call (§4), booked on the run-wide ledger
    // the caps are checked against (§2.7). Written as soon as the step's
    // messages are, before anything else: a crash after this point resumes
    // from the saved step and never runs the call again, so its row must
    // already be there.
    const priced = await ledger.record(deps, threadId, stepUsage);

    // The clients see those calls end, before the step is committed.
    for (const r of step.cutResults) await input.publishChunk?.(r);

    // A replay boundary (§2.2). Everything this step produced is now durable
    // history, so a reconnecting client must NOT also replay its chunks — it
    // would render the same text twice, once from the message and once from
    // the stream that produced it. Persisted (not a bus notice) because the
    // snapshot needs its seq to know where durable ends and live begins.
    // It carries the step's finish and usage: a run stream turns it into
    // its STEP_FINISHED, at the moment the step is saved.
    await publish(deps, threadId, 'STEP_COMMITTED', {
      index: stepsRun,
      agentId: input.agentId,
      step: stepsRun + 1,
      finishReason: step.finishReason,
      inputTokens: priced.inputTokens,
      cachedInputTokens: priced.cacheReadInputTokens,
      outputTokens: priced.outputTokens,
      totalTokens: priced.totalTokens,
    });
    // The step is durable now, tool calls included, so the parks it raised
    // can be written: WAITING_FOR_INPUT and the approval requests.
    await input.commitParks?.();

    lastInput = priced.inputTokens;
    addAttribution(attribution, priced);
    tokensUsed += priced.totalTokens;
    lastText = cutText + (step.text ?? '');
    cutText = '';
    lastFinishReason = step.finishReason;
    stepsRun += 1;
    if (input.progress) input.progress.steps = stepsRun;

    // §2.9: one row per step in the platform's OWN store, plus a bus-only
    // notice so live dashboards see it. The notice is not persisted to the
    // caller's event log — operational history is not their data to carry.
    const marker: StepRecord = {
      runId: input.runId ?? '',
      threadId,
      agentId: input.agentId,
      index: stepsRun,
      durationMs: Date.now() - stepStartedAt,
      finishReason: step.finishReason,
      inputTokens: priced.inputTokens,
      cachedInputTokens: priced.cacheReadInputTokens,
      outputTokens: priced.outputTokens,
      totalTokens: priced.totalTokens,
      tools: (step.toolResults ?? [])
        .map((r: any) => r?.toolName)
        .filter(Boolean) as string[],
      at: new Date(),
      ...(deps.config.recordPayloads
        ? {
            // Left out when empty, as the Go runtime does.
            ...(step.text ? { text: cap(step.text, deps.config.payloadCapChars) } : {}),
            toolCalls: (step.toolResults ?? []).map((r: any) => ({
              toolName: r?.toolName,
              args: capValue(r?.args, deps.config.payloadCapChars),
              result: capValue(r?.result, deps.config.payloadCapChars),
            })),
          }
        : {}),
    };
    if (input.runId) await deps.admin.steps.record(marker);
    await publishNotice(deps, threadId, 'STEP_FINISHED', marker);

    // §2.5 park: a requiresConfirmation tool returned the sentinel — the
    // segment ends here on WAITING_FOR_INPUT (set by parkForApproval).
    const parkedResult = (step.toolResults ?? []).find((r: any) => isParked(r?.result));
    if (parkedResult) {
      parked = true;
      parkedToolCallId = (parkedResult.result as any)[HITL_PARKED];
      break;
    }

    // Budget checks BETWEEN steps (§2.1, §4).
    // A reply cut off at the output limit goes on, a few times in a run.
    const goOn = step.finishReason === 'length' && stepsLeft > 0 && !input.abortSignal.aborted
      && await outputRetryLeft();
    let willContinue = step.finishReason === 'tool-calls' || goOn;
    if (await capHit(marker, willContinue)) break;
    if (goOn) {
      await addHostNote(OUTPUT_LIMIT_NOTE, OUTPUT_LIMIT_SOURCE);
      outputRetries = (outputRetries ?? 0) + 1;
      if (!step.hasToolCall) cutText = lastText;
    }

    // What the user sent while the step ran goes in now, after the step's
    // tool results. Taken, it keeps the run going even past a final answer:
    // the run goes on to answer it.
    const took = stepsLeft > 0 && !input.abortSignal.aborted ? await takeInbox() : 0;

    // The run is about to end on a final answer: the host may add a note and
    // give the model one more step to act on it (see FinishCheck). Only on a
    // normal finish with nothing else to answer and a step left to take.
    if (!willContinue && took === 0 && input.finishCheck && step.finishReason === 'stop'
      && stepsLeft > 0 && !input.abortSignal.aborted) {
      // The hook gets the run's abort signal, so a stop reaches it.
      const note = await input.finishCheck.note(deps, {
        threadId, ...(input.runId ? { runId: input.runId } : {}), state: input.state ?? {},
        text: lastText, steps: stepsRun, abortSignal: input.abortSignal,
      });
      if (note && !input.abortSignal.aborted) {
        // The caps again, now that another step would follow. No budget for
        // it: the run still ends on its own answer, a normal finish, not a
        // budget stop.
        if (await capHit(marker, true)) {
          tokenExhausted = false;
          costExhausted = false;
        } else {
          await addHostNote(note, FINISH_CHECK_SOURCE);
          willContinue = true;
        }
      }
    }

    // 'tool-calls' → the SDK executed the step's tools; the loop feeds the
    // results back. Anything else ('stop', …) ends the run, unless a note or
    // a message was just added.
    if (!willContinue && took === 0) break;

    // The next step's prompt is past the line: compact before sending it.
    const c = input.compaction;
    if (c && stepsLeft > 0 && promptTokens > compactAt && !input.abortSignal.aborted) {
      if (input.fenced?.()) throw new RunLockLostError(); // the summary is a write too
      let compacted: { messages: Array<any>; tokens: number };
      try {
        compacted = await c.compact();
      } catch (err) {
        if (input.abortSignal.aborted) break; // a stop during the summary call
        // The prompt is past the line, not past the window, so the next step
        // can still go as it is. A failed summary is not worth failing the run
        // for; the next try waits a while.
        ((deps.log ?? console) as { warn?: (m: string, ...r: unknown[]) => void }).warn?.(
          'compaction between steps failed; going on without it', {
            threadId, runId: input.runId, err: err instanceof Error ? err.message : String(err),
          });
        compactAt = promptTokens + c.tail;
        continue;
      }
      if (input.abortSignal.aborted) break;
      // In place: the caller holds this array.
      input.messages.splice(0, input.messages.length, ...compacted.messages);
      promptTokens = compacted.tokens;
      compactAt = c.line;
      // The last step's input count was for the old, larger prompt: a cut-off
      // next call must not be billed at that size.
      lastInput = 0;
      // The summary call was billed to the run: it may have used up what the
      // caps allowed.
      if (await capHit(marker, true)) break;
      if (compacted.tokens > c.line) {
        // What is left is the latest step or two, and they alone are past the
        // line. The call goes as it is and the provider decides; the next try
        // waits until there is more to cut.
        compactAt = compacted.tokens + c.tail;
        ((deps.log ?? console) as { warn?: (m: string, ...r: unknown[]) => void }).warn?.(
          'prompt still past the compaction line after compacting between steps', {
            threadId, runId: input.runId, estimatedTokens: compacted.tokens, lineTokens: c.line,
          });
      }
    }
  }

  return {
    text: lastText,
    finishReason: lastFinishReason,
    attribution,
    tokensUsed,
    parked,
    parkedToolCallId,
    aborted: input.abortSignal.aborted,
    interrupted,
    steps: stepsRun,
    costExhausted,
    tokenExhausted,
  };
}

/** Sum one recorded call into a segment's running attribution (§4). */
function addAttribution(into: TokenAttribution, u: NewUsage): void {
  into.inputTokens += u.inputTokens;
  into.cachedInputTokens += u.cacheReadInputTokens;
  into.outputTokens += u.outputTokens;
  into.totalTokens += u.totalTokens;
}

/** The row for a call that never reported a finish: a user stop, or the
 *  provider failing mid-stream (§4).
 *
 *  The provider still billed for it, so the counters are filled in from what
 *  IS known: the previous call's input count for the prompt that was certainly
 *  sent, and the same estimator compaction measures context fill with, over
 *  the text that actually streamed — so context fill and the cost of a cut-off
 *  step follow one rule. `estimated` marks the row, so a bill built from these
 *  rows can say which lines are guesses. */
function unfinishedUsage(
  input: LoopInput,
  step: number,
  streamedText: string,
  outcome: 'aborted' | 'error',
  lastInput: number,
): NewUsage {
  const outputTokens = streamedText ? estimateTokens(streamedText) : 0;
  return {
    runId: input.billingRunId,
    agentId: input.agentId,
    agentName: input.agentName,
    kind: 'step',
    step,
    model: input.modelKey,
    modelId: input.modelId,
    inputTokens: lastInput,
    cacheReadInputTokens: 0,
    cacheWriteInputTokens: 0,
    outputTokens,
    reasoningTokens: 0,
    totalTokens: lastInput + outputTokens,
    outcome,
    estimated: true,
  };
}
